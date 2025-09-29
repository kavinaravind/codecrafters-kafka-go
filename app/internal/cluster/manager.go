package cluster

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"

	"github.com/codecrafters-io/kafka-starter-go/app/internal/kafka/util"
	"github.com/google/uuid"
)

const (
	topicRecordType     = 0
	partitionRecordType = 1
)

// Topic represents information about a single topic.
type Topic struct {
	Name       string
	ID         uuid.UUID
	Partitions map[int32]Partition
}

// Partition represents information about a single partition.
type Partition struct {
	ID int32
}

// Manager is responsible for managing the cluster state, including topics and partitions.
type Manager struct {
	dataDir    string
	topics     map[string]*Topic
	topicsByID map[uuid.UUID]*Topic
}

// NewManager creates a new Manager and loads the initial cluster metadata.
func NewManager(dataDir string) (*Manager, error) {
	m := &Manager{
		dataDir:    dataDir,
		topics:     make(map[string]*Topic),
		topicsByID: make(map[uuid.UUID]*Topic),
	}
	if err := m.loadMetadata(); err != nil {
		return nil, fmt.Errorf("failed to load metadata: %w", err)
	}
	return m, nil
}

// GetTopics returns all the topics managed by the broker.
func (m *Manager) GetTopics() []*Topic {
	topics := make([]*Topic, 0, len(m.topics))
	for _, topic := range m.topics {
		topics = append(topics, topic)
	}
	return topics
}

// GetTopic returns a specific topic by name.
func (m *Manager) GetTopic(name string) (*Topic, bool) {
	topic, ok := m.topics[name]
	return topic, ok
}

// loadMetadata reads the cluster metadata log and populates the manager's state.
func (m *Manager) loadMetadata() error {
	logPath := filepath.Join(m.dataDir, "__cluster_metadata-0", "00000000000000000000.log")

	file, err := os.Open(logPath)
	if err != nil {
		return err
	}
	defer file.Close()

	r := bufio.NewReader(file)

	for {
		// Read the 12-byte record batch header (Base Offset + Batch Length)
		header := make([]byte, 12)
		_, err := io.ReadFull(r, header)
		if err != nil {
			if err == io.EOF {
				break
			}
			return fmt.Errorf("failed to read record batch header: %w", err)
		}

		// Retrieve the length of the batch
		batchLength := binary.BigEndian.Uint32(header[8:12])

		// Read the rest of the batch
		batchData := make([]byte, batchLength)
		_, err = io.ReadFull(r, batchData)
		if err != nil {
			return fmt.Errorf("failed to read batch data: %w", err)
		}

		// Parse the record batch to extract records
		err = m.parseRecordBatch(batchData)
		if err != nil {
			log.Printf("warning: could not parse record batch: %v\n", err)
		}
	}

	return nil
}

// parseRecordBatch parses a record batch and updates the manager's state.
//
// Per the spec, the batch data starts with PartitionLeaderEpoch.
// We need to skip the batch header to get to the records.
// The offset to Records Length is 45 bytes.
func (m *Manager) parseRecordBatch(data []byte) error {

	const recordsLengthOffset = 45
	const recordsStartOffset = 49 // 45 + 4 bytes for Records Length

	if len(data) < recordsStartOffset {
		return fmt.Errorf("batch data too short for header: got %d bytes", len(data))
	}

	magic := data[4]
	if magic != 2 {
		return fmt.Errorf("unsupported magic byte in record batch: %d", magic)
	}

	recordsLength := binary.BigEndian.Uint32(data[recordsLengthOffset:recordsStartOffset])
	r := bytes.NewReader(data[recordsStartOffset:])

	for i := 0; i < int(recordsLength); i++ {
		if err := m.parseRecord(r); err != nil {
			return fmt.Errorf("at record %d: %w", i, err)
		}
	}

	return nil
}

// parseRecord parses a single record from the batch.
//
// Record:
// - Length(varint)
// - Attributes(int8)
// - TimestampDelta(varint)
// - OffsetDelta(varint)
// - KeyLength(varint)
// - Key
// - ValueLength(varint)
// - Value
// - Headers
func (m *Manager) parseRecord(r *bytes.Reader) error {
	// Record Length
	_, err := binary.ReadUvarint(r)
	if err != nil {
		return fmt.Errorf("failed to read record length: %w", err)
	}

	// Attributes
	if _, err = r.ReadByte(); err != nil {
		return fmt.Errorf("failed to read attributes: %w", err)
	}

	// Timestamp Delta
	if _, err = binary.ReadUvarint(r); err != nil {
		return fmt.Errorf("failed to read timestamp delta: %w", err)
	}

	// Offset Delta
	if _, err = binary.ReadUvarint(r); err != nil {
		return fmt.Errorf("failed to read offset delta: %w", err)
	}

	// Read Key
	key, err := util.ReadVarintBytes(r)
	if err != nil {
		return fmt.Errorf("failed to read key: %w", err)
	}

	// Read Value
	value, err := util.ReadVarintBytes(r)
	if err != nil {
		return fmt.Errorf("failed to read value: %w", err)
	}

	// This is likely a feature level record or another control record
	// with a null key. We can ignore it for now.
	if key == nil {
		return nil
	}

	if len(key) != 2 {
		// Not a metadata record we are interested in, skip.
		return nil
	}

	recordType := int16(binary.BigEndian.Uint16(key))

	switch recordType {
	case topicRecordType:
		valReader := bytes.NewReader(value)

		// Type (int16) + Version (int16)
		header := make([]byte, 4)
		if _, err := io.ReadFull(valReader, header); err != nil {
			return fmt.Errorf("failed to read topic record header: %w", err)
		}
		// We are not using type/version for now. Type should be 0 for TopicRecord.

		// Name
		topicName, err := util.ReadCompactString(valReader)
		if err != nil {
			return fmt.Errorf("failed to read topic name from record value: %w", err)
		}

		// Topic ID
		var topicUUID uuid.UUID
		if _, err := io.ReadFull(valReader, topicUUID[:]); err != nil {
			return fmt.Errorf("failed to read topic id from record value: %w", err)
		}

		topic := &Topic{
			Name:       topicName,
			ID:         topicUUID,
			Partitions: make(map[int32]Partition),
		}

		m.topics[topic.Name] = topic
		m.topicsByID[topic.ID] = topic

	case partitionRecordType:
		valReader := bytes.NewReader(value)

		// Type (int16) + Version (int16)
		header := make([]byte, 4)
		if _, err := io.ReadFull(valReader, header); err != nil {
			return fmt.Errorf("failed to read partition record header: %w", err)
		}

		var partitionID int32
		if err := binary.Read(valReader, binary.BigEndian, &partitionID); err != nil {
			return fmt.Errorf("failed to read partition id: %w", err)
		}

		var topicUUID uuid.UUID
		if _, err := io.ReadFull(valReader, topicUUID[:]); err != nil {
			return fmt.Errorf("failed to read topic id for partition: %w", err)
		}

		targetTopic, ok := m.topicsByID[topicUUID]
		if !ok {
			fmt.Printf("warning: found partition for unknown topic UUID %s\n", topicUUID)
			return nil
		}

		targetTopic.Partitions[partitionID] = Partition{
			ID: partitionID,
		}
	}

	return nil
}
