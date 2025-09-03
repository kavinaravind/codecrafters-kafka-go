package kafka

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
)

type Request struct {
	Size   int32          `json:"message_size"`
	Header *RequestHeader `json:"header"`
	Body   RequestBody    `json:"body"`
}

func NewRequest(size int32) *Request {
	return &Request{
		Size:   size,
		Header: NewRequestHeader(),
		Body:   nil,
	}
}

func (r *Request) Encode() []byte {
	buf := make([]byte, 4+int(r.Size)) // message_size + header + body

	headerBytes := r.Header.Encode()
	bodyBytes := r.Body.Encode()

	binary.BigEndian.PutUint32(buf[0:4], uint32(r.Size))
	copy(buf[4:4+len(headerBytes)], headerBytes)
	copy(buf[4+len(headerBytes):], bodyBytes)

	return buf
}

const headerSize = 8

func (r *Request) Decode(data []byte) error {
	if len(data) < headerSize {
		return fmt.Errorf("invalid request length")
	}

	if err := r.Header.Decode(data[:headerSize]); err != nil {
		return err
	}

	bodyData := data[headerSize:]
	switch r.Header.ApiKey {
	case ApiVersionsKey, DescribeTopicPartitionsKey:
		body := NewAPIVersionsRequestBody()
		if err := body.Decode(bodyData); err != nil {
			return err
		}
		r.Body = body
	default:
		body := NewGenericRequestBody()
		if err := body.Decode(bodyData); err != nil {
			return err
		}
		r.Body = body
	}

	return nil
}

type RequestHeader struct {
	ApiKey        int16  `json:"request_api_key"`
	ApiVersion    int16  `json:"request_api_version"`
	CorrelationID int32  `json:"correlation_id"`
	ClientID      string `json:"client_id"`
	TagBuffer     []byte `json:"tag_buffer"`
}

func NewRequestHeader() *RequestHeader {
	return &RequestHeader{}
}

func (h *RequestHeader) Encode() []byte {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint16(buf[0:2], uint16(h.ApiKey))
	binary.BigEndian.PutUint16(buf[2:4], uint16(h.ApiVersion))
	binary.BigEndian.PutUint32(buf[4:8], uint32(h.CorrelationID))

	// Encode ClientID as Kafka compact string
	strBytes := []byte(h.ClientID)
	length := len(strBytes) + 1
	buf = append(buf, byte(length))
	buf = append(buf, strBytes...)

	// TagBuffer: always starts with a varint (1 byte) for number of tagged fields
	buf = append(buf, 0) // zero tagged fields
	buf = append(buf, h.TagBuffer...)
	return buf
}

func (h *RequestHeader) Decode(data []byte) error {
	if len(data) < 8 {
		return fmt.Errorf("invalid header length")
	}

	h.ApiKey = int16(binary.BigEndian.Uint16(data[0:2]))
	h.ApiVersion = int16(binary.BigEndian.Uint16(data[2:4]))
	h.CorrelationID = int32(binary.BigEndian.Uint32(data[4:8]))

	// Decode ClientID as Kafka compact string
	if len(data) == 8 {
		h.ClientID = ""
		h.TagBuffer = nil
		return nil
	}
	length := int(data[8])
	if length == 0 {
		h.ClientID = ""
		h.TagBuffer = nil
		return nil
	}
	if len(data) < 8+length+1 {
		return fmt.Errorf("not enough bytes for client id and tag section in header")
	}
	h.ClientID = string(data[9 : 8+length])
	// TagBuffer: starts after compact string and tag section (1 byte)
	tagSectionOffset := 8 + length
	// skip tag count byte (data[tagSectionOffset])
	h.TagBuffer = data[tagSectionOffset+1:]
	return nil
}

type RequestBody interface {
	Encode() []byte
	Decode([]byte) error
}

type GenericRequestBody struct {
	ClientID string `json:"client_id"`
}

func NewGenericRequestBody() *GenericRequestBody {
	return &GenericRequestBody{}
}

func (b *GenericRequestBody) Encode() []byte {
	// Kafka compact string: varint length (len+1), then UTF-8 bytes
	strBytes := []byte(b.ClientID)
	length := len(strBytes) + 1

	buf := make([]byte, 0, length+1)

	// Write length as varint (single byte for small strings)
	buf = append(buf, byte(length))
	buf = append(buf, strBytes...)

	return buf
}

func (b *GenericRequestBody) Decode(data []byte) error {
	if len(data) < 1 {
		return fmt.Errorf("invalid generic request body length")
	}

	length := int(data[0])
	if length == 0 {
		b.ClientID = ""
		return nil
	}
	if len(data) < length {
		return fmt.Errorf("not enough bytes for client id")
	}

	b.ClientID = string(data[1:length])

	return nil
}

func DecodeRequest(conn net.Conn) (*Request, error) {
	// 1) Read the first 4 bytes of the incoming data stream to determine the message size
	sizeBuf := make([]byte, 4)
	_, err := io.ReadFull(conn, sizeBuf)
	if err != nil {
		return nil, err
	}

	// 2) Determine the message size
	messageSize := int32(binary.BigEndian.Uint32(sizeBuf))
	if messageSize <= 0 {
		return nil, fmt.Errorf("invalid message size: %d", messageSize)
	}

	// 3) Create a new request
	request := NewRequest(messageSize)

	// 4) Read the rest of the message based on the determined size (header + body)
	msgBuf := make([]byte, messageSize)
	_, err = io.ReadFull(conn, msgBuf)
	if err != nil {
		return nil, err
	}

	// 5) Decode the request
	err = request.Decode(msgBuf)
	if err != nil {
		return nil, err
	}

	// 6) Return the decoded request
	return request, nil
}
