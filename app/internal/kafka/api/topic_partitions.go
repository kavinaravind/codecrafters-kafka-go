package api

import (
	"encoding/binary"
	"fmt"
	"log"
	"sort"

	"github.com/codecrafters-io/kafka-starter-go/app/internal/cluster"
	"github.com/codecrafters-io/kafka-starter-go/app/internal/kafka/util"
	"github.com/google/uuid"
)

// Topic represents a topic with its name and associated tag buffer.
type Topic struct {
	Name      string `json:"name"`
	TagBuffer []byte `json:"tag_buffer"`
}

// DescribeTopicPartitionsRequestBody represents the request body for the DescribeTopicPartitions Kafka API.
type DescribeTopicPartitionsRequestBody struct {
	Topics                 []Topic
	ResponsePartitionLimit int32
	Cursor                 int8
	TagBuffer              []byte
}

// NewDescribeTopicPartitionsRequestBody creates a new DescribeTopicPartitionsRequestBody instance.
func NewDescribeTopicPartitionsRequestBody() *DescribeTopicPartitionsRequestBody {
	return &DescribeTopicPartitionsRequestBody{}
}

// Encode encodes the DescribeTopicPartitionsRequestBody into a byte slice.
func (b *DescribeTopicPartitionsRequestBody) Encode() []byte {
	buf := make([]byte, 0)

	// Topics Array
	buf = append(buf, byte(len(b.Topics)+1)) // Compact Array length
	for _, topic := range b.Topics {
		buf = append(buf, util.EncodeCompactString(topic.Name)...)
		// Tagged fields for Topic struct, which is empty.
		buf = append(buf, 0)
	}

	// ResponsePartitionLimit
	respLimit := make([]byte, 4)
	binary.BigEndian.PutUint32(respLimit, uint32(b.ResponsePartitionLimit))
	buf = append(buf, respLimit...)

	// Cursor
	buf = append(buf, byte(b.Cursor))

	// Tag Buffer
	buf = append(buf, 0)
	buf = append(buf, b.TagBuffer...)

	return buf
}

// Decode decodes the byte slice into the DescribeTopicPartitionsRequestBody.
func (b *DescribeTopicPartitionsRequestBody) Decode(data []byte) error {
	offset := 0

	// Topics
	if len(data) < 1 {
		return fmt.Errorf("not enough data for topics array length")
	}
	topicsCount := int(data[offset]) - 1
	offset++
	if topicsCount < 0 {
		return fmt.Errorf("invalid topics array length: %d", topicsCount)
	}

	if topicsCount > 0 {
		b.Topics = make([]Topic, topicsCount)
		for i := range topicsCount {
			if len(data) < offset+1 {
				return fmt.Errorf("not enough data for topic string length")
			}
			stringLen := int(data[offset]) - 1
			offset++

			if stringLen > 0 {
				if len(data) < offset+stringLen {
					return fmt.Errorf("not enough data for topic string value")
				}
				b.Topics[i].Name = string(data[offset : offset+stringLen])
				offset += stringLen
			}

			// Tagged fields for Topic struct
			if len(data) < offset+1 {
				return fmt.Errorf("not enough data for topic tag section")
			}
			if data[offset] != 0 {
				return fmt.Errorf("expected 0 for topic tag section, got %d", data[offset])
			}
			offset++
		}
	} else {
		b.Topics = nil
	}

	// ResponsePartitionLimit
	if len(data) < offset+4 {
		return fmt.Errorf("not enough data for ResponsePartitionLimit")
	}
	b.ResponsePartitionLimit = int32(binary.BigEndian.Uint32(data[offset : offset+4]))
	offset += 4

	// Cursor
	if len(data) < offset+1 {
		return fmt.Errorf("not enough data for Cursor")
	}
	b.Cursor = int8(data[offset])
	offset++

	// TagBuffer for request body
	if len(data) < offset+1 {
		return fmt.Errorf("not enough data for tag buffer length")
	}
	if data[offset] != 0 {
		return fmt.Errorf("expected 0 for request tag section, got %d", data[offset])
	}

	return nil
}

// PartitionResponse represents the response information for a single partition.
type PartitionResponse struct {
	PartitionIndex         int32
	ErrorCode              int16
	LeaderId               int32
	LeaderEpoch            int32
	ReplicaNodes           []int32
	IsrNodes               []int32
	OfflineReplicas        []int32
	EligibleLeaderReplicas []int32
	LastKnownElr           []int32
	TagBuffer              []byte
}

// TopicResponse represents the response information for a single topic.
type TopicResponse struct {
	ErrorCode            int16
	Name                 string
	ID                   uuid.UUID
	IsInternal           int8
	Partitions           []PartitionResponse
	AuthorizedOperations int32
	TagBuffer            []byte
}

// DescribeTopicPartitionsResponseBody represents the response body for the DescribeTopicPartitions Kafka API.
type DescribeTopicPartitionsResponseBody struct {
	ThrottleTimeMs int32
	Topics         []TopicResponse
	NextCursor     int8
	TagBuffer      []byte
}

// NewDescribeTopicPartitionsResponseBody creates a new DescribeTopicPartitionsResponseBody instance.
func NewDescribeTopicPartitionsResponseBody() *DescribeTopicPartitionsResponseBody {
	return &DescribeTopicPartitionsResponseBody{}
}

// ProcessRequest processes the DescribeTopicPartitionsRequestBody and populates the response with placeholder data.
func (b *DescribeTopicPartitionsResponseBody) ProcessRequest(request *DescribeTopicPartitionsRequestBody, manager *cluster.Manager) {
	logTopics := manager.GetTopics()
	for _, t := range logTopics {
		log.Printf("Topic: %s, ID: %s, Partitions: %v", t.Name, t.ID.String(), t.Partitions)
	}

	b.Topics = make([]TopicResponse, len(request.Topics))
	for i, topic := range request.Topics {
		t, ok := manager.GetTopic(topic.Name)
		if !ok {
			b.Topics[i] = TopicResponse{
				ErrorCode: 3, // UNKNOWN_TOPIC_OR_PARTITION
				Name:      topic.Name,
			}
		} else {
			partitions := make([]PartitionResponse, 0, len(t.Partitions))

			// Sort partition IDs for deterministic ordering in the response.
			pids := make([]int, 0, len(t.Partitions))
			for pid := range t.Partitions {
				pids = append(pids, int(pid))
			}
			sort.Ints(pids)

			for _, pid := range pids {
				// In a real broker, this info comes from the controller. We'll use placeholders.
				// Broker ID 1 is the leader and only replica/ISR member.
				partitions = append(partitions, PartitionResponse{
					PartitionIndex:  int32(pid),
					ErrorCode:       0,
					LeaderId:        1,
					LeaderEpoch:     0,
					ReplicaNodes:    []int32{1},
					IsrNodes:        []int32{1},
					OfflineReplicas: []int32{},
				})
			}

			b.Topics[i] = TopicResponse{
				ErrorCode:  0, // No error
				Name:       t.Name,
				ID:         t.ID,
				Partitions: partitions,
			}
		}
	}
}

// Encode encodes the DescribeTopicPartitionsResponseBody into a byte slice.
func (b *DescribeTopicPartitionsResponseBody) Encode() []byte {
	buf := make([]byte, 0)

	// ThrottleTimeMs
	throttleBuf := make([]byte, 4)
	binary.BigEndian.PutUint32(throttleBuf, uint32(b.ThrottleTimeMs))
	buf = append(buf, throttleBuf...)

	// Topics
	buf = append(buf, byte(len(b.Topics)+1)) // uvarint length
	for _, topic := range b.Topics {
		// ErrorCode
		errBuf := make([]byte, 2)
		binary.BigEndian.PutUint16(errBuf, uint16(topic.ErrorCode))
		buf = append(buf, errBuf...)

		// Name
		buf = append(buf, util.EncodeCompactString(topic.Name)...)

		// ID
		buf = append(buf, topic.ID[:]...)

		// Is Internal
		buf = append(buf, byte(topic.IsInternal))

		// Partitions
		buf = append(buf, util.EncodeCompactArrayLength(len(topic.Partitions))...)
		for _, part := range topic.Partitions {
			partBuf := make([]byte, 10) // For PartitionIndex, ErrorCode, LeaderId, LeaderEpoch
			binary.BigEndian.PutUint32(partBuf[0:4], uint32(part.PartitionIndex))
			binary.BigEndian.PutUint16(partBuf[4:6], uint16(part.ErrorCode))
			binary.BigEndian.PutUint32(partBuf[6:10], uint32(part.LeaderId))
			buf = append(buf, partBuf...)

			// LeaderEpoch
			leaderEpochBuf := make([]byte, 4)
			binary.BigEndian.PutUint32(leaderEpochBuf, uint32(part.LeaderEpoch))
			buf = append(buf, leaderEpochBuf...)

			// ReplicaNodes
			buf = append(buf, util.EncodeCompactArrayLength(len(part.ReplicaNodes))...)
			for _, replica := range part.ReplicaNodes {
				replicaBuf := make([]byte, 4)
				binary.BigEndian.PutUint32(replicaBuf, uint32(replica))
				buf = append(buf, replicaBuf...)
			}

			// IsrNodes
			buf = append(buf, util.EncodeCompactArrayLength(len(part.IsrNodes))...)
			for _, isr := range part.IsrNodes {
				isrBuf := make([]byte, 4)
				binary.BigEndian.PutUint32(isrBuf, uint32(isr))
				buf = append(buf, isrBuf...)
			}

			// OfflineReplicas
			buf = append(buf, util.EncodeCompactArrayLength(len(part.OfflineReplicas))...)
			// No tagged fields for partition response
			buf = append(buf, 0)
		}

		// Authorized Operations
		authOpsBuf := make([]byte, 4)
		binary.BigEndian.PutUint32(authOpsBuf, uint32(topic.AuthorizedOperations))
		buf = append(buf, authOpsBuf...)

		// Tag Buffer
		buf = append(buf, 0)
	}

	// Next Cursor
	buf = append(buf, 0xff)

	// Tag Buffer
	buf = append(buf, 0x00)

	return buf
}
