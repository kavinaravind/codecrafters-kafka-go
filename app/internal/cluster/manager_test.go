package cluster

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/google/uuid"
)

// newTestRecord is a helper to construct a Kafka record in its binary format for testing.
func newTestRecord(key, value []byte) []byte {
	var payload []byte
	tmp := make([]byte, binary.MaxVarintLen64)

	// Attributes (int8)
	payload = append(payload, 0)

	// TimestampDelta (varint)
	n := binary.PutUvarint(tmp, 0)
	payload = append(payload, tmp[:n]...)

	// OffsetDelta (varint)
	n = binary.PutUvarint(tmp, 0)
	payload = append(payload, tmp[:n]...)

	// Key
	if key != nil {
		n = binary.PutVarint(tmp, int64(len(key)))
		payload = append(payload, tmp[:n]...)
		payload = append(payload, key...)
	} else {
		n = binary.PutVarint(tmp, -1)
		payload = append(payload, tmp[:n]...)
	}

	// Value
	if value != nil {
		n = binary.PutVarint(tmp, int64(len(value)))
		payload = append(payload, tmp[:n]...)
		payload = append(payload, value...)
	} else {
		n = binary.PutVarint(tmp, -1)
		payload = append(payload, tmp[:n]...)
	}

	// Headers (0 headers)
	n = binary.PutUvarint(tmp, 0)
	payload = append(payload, tmp[:n]...)

	// Prepend total length of payload
	var record []byte
	n = binary.PutUvarint(tmp, uint64(len(payload)))
	record = append(record, tmp[:n]...)
	record = append(record, payload...)

	return record
}

// newTopicRecordValue is a helper to construct the binary value for a topic record.
func newTopicRecordValue(name string, id uuid.UUID) []byte {
	var value []byte
	// Header (type=0, version=0)
	value = append(value, 0, 0, 0, 0)

	// Name (compact string)
	nameBytes := []byte(name)
	tmp := make([]byte, binary.MaxVarintLen32)
	n := binary.PutUvarint(tmp, uint64(len(nameBytes)+1))
	value = append(value, tmp[:n]...)
	value = append(value, nameBytes...)

	// Topic ID
	value = append(value, id[:]...)
	return value
}

func TestParseRecord_Topic(t *testing.T) {
	manager := &Manager{
		topics:     make(map[string]*Topic),
		topicsByID: make(map[uuid.UUID]*Topic),
	}

	topicName := "my-test-topic"
	expectedID, _ := uuid.Parse("f1b3f3a3-6b3b-4b3b-8b3b-3b3b3b3b3b3b")

	keyJSON := []byte(`{"type":"topic"}`)
	valueBinary := newTopicRecordValue(topicName, expectedID)

	recordBytes := newTestRecord(keyJSON, valueBinary)
	reader := bytes.NewReader(recordBytes)

	if err := manager.parseRecord(reader); err != nil {
		t.Fatalf("parseRecord() returned an unexpected error: %v", err)
	}

	topic, ok := manager.GetTopic(topicName)
	if !ok {
		t.Fatalf("topic '%s' not found in manager", topicName)
	}

	if topic.ID != expectedID {
		t.Errorf("expected topic ID '%s', got '%s'", expectedID, topic.ID)
	}
}
