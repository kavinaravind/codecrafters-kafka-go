package kafka

import (
	"encoding/binary"
	"fmt"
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
	buf = append(buf, byte(len(b.Topics)+1))
	for _, topic := range b.Topics {
		buf = append(buf, encodeCompactString(topic.Name)...)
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
	topicsLen := int(data[offset])
	offset++
	if topicsLen == 0 {
		b.Topics = nil
	} else {
		topics := make([]Topic, 0, topicsLen-1)
		for i := 0; i < topicsLen-1; i++ {
			if len(data) < offset+1 {
				return fmt.Errorf("not enough data for topic string length")
			}
			strLen := int(data[offset])
			offset++
			if strLen == 0 {
				topics = append(topics, Topic{})
				continue
			}
			if len(data) < offset+strLen-1 {
				return fmt.Errorf("not enough data for topic string value")
			}
			topics = append(topics, Topic{
				Name:      string(data[offset : offset+strLen-1]),
				TagBuffer: []byte{},
			})
			offset += strLen
		}
		b.Topics = topics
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

	// TagBuffer
	if len(data) < offset+1 {
		return fmt.Errorf("not enough data for tag buffer length")
	}
	// The number of tagged fields is encoded as an unsigned varint.
	// For a count of 0, this is a single byte with value 0.
	tagCount := data[offset]
	offset++
	if tagCount == 0 {
		b.TagBuffer = []byte{}
	} // A full implementation would parse tags here.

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

func (b *DescribeTopicPartitionsResponseBody) ProcessRequest(request *Request) {
	reqBody, ok := request.Body.(*DescribeTopicPartitionsRequestBody)
	if !ok {
		return
	}
	b.Topics = make([]TopicResponse, len(reqBody.Topics))
	for i, topicName := range reqBody.Topics {
		b.Topics[i] = TopicResponse{
			ErrorCode:  3,
			Name:       topicName.Name,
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
		buf = append(buf, encodeCompactString(topic.Name)...)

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
	buf = append(buf, byte(b.NextCursor))

	// Tag Buffer
	buf = append(buf, 0)

	return buf
}
