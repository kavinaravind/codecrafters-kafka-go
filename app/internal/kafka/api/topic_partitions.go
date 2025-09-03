package api

import (
	"encoding/binary"
	"fmt"

	"github.com/codecrafters-io/kafka-starter-go/app/internal/kafka/util"
)

type Topic struct {
	Name      string `json:"name"`
	TagBuffer []byte `json:"tag_buffer"`
}

type DescribeTopicPartitionsRequestBody struct {
	Topics                 []Topic
	ResponsePartitionLimit int32
	Cursor                 int8
	TagBuffer              []byte
}

func NewDescribeTopicPartitionsRequestBody() *DescribeTopicPartitionsRequestBody {
	return &DescribeTopicPartitionsRequestBody{}
}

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
		for i := 0; i < topicsCount; i++ {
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

type TopicResponse struct {
	ErrorCode            int16
	Name                 string
	ID                   [16]byte
	IsInternal           int8
	Partitions           []byte
	AuthorizedOperations int32
	TagBuffer            []byte
}

type DescribeTopicPartitionsResponseBody struct {
	ThrottleTimeMs int32
	Topics         []TopicResponse
	NextCursor     int8
	TagBuffer      []byte
}

func NewDescribeTopicPartitionsResponseBody() *DescribeTopicPartitionsResponseBody {
	return &DescribeTopicPartitionsResponseBody{}
}

func (b *DescribeTopicPartitionsResponseBody) ProcessRequest(request *DescribeTopicPartitionsRequestBody) {
	b.Topics = make([]TopicResponse, len(request.Topics))
	for i, topic := range request.Topics {
		b.Topics[i] = TopicResponse{
			ErrorCode:  3,
			Name:       topic.Name,
			ID:         [16]byte{},
			Partitions: []byte{},
		}
	}
}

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
		buf = append(buf, byte(len(topic.Partitions)+1))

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
