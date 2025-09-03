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
	headerBytes := r.Header.Encode()
	bodyBytes := r.Body.Encode()

	totalSize := len(headerBytes) + len(bodyBytes)

	buf := make([]byte, 4+totalSize)

	binary.BigEndian.PutUint32(buf[0:4], uint32(totalSize))
	copy(buf[4:4+len(headerBytes)], headerBytes)
	copy(buf[4+len(headerBytes):], bodyBytes)

	return buf
}

func (r *Request) Decode(data []byte) error {
	if len(data) < 8 {
		return fmt.Errorf("invalid request length")
	}

	offset, err := r.Header.Decode(data)
	if err != nil {
		return err
	}

	bodyData := data[offset:]
	switch r.Header.ApiKey {
	case ApiVersionsKey:
		body := NewAPIVersionsRequestBody()
		if err := body.Decode(bodyData); err != nil {
			return err
		}
		r.Body = body
	case DescribeTopicPartitionsKey:
		body := NewDescribeTopicPartitionsRequestBody()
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

	buf = append(buf, encodeCompactString(h.ClientID)...)
	buf = append(buf, encodeByteArray(h.TagBuffer)...)

	return buf
}

func (h *RequestHeader) Decode(data []byte) (int, error) {
	if len(data) < 8 {
		return 0, fmt.Errorf("invalid header length")
	}

	h.ApiKey = int16(binary.BigEndian.Uint16(data[0:2]))
	h.ApiVersion = int16(binary.BigEndian.Uint16(data[2:4]))
	h.CorrelationID = int32(binary.BigEndian.Uint32(data[4:8]))

	if len(data) == 8 {
		return 8, nil
	}

	if len(data) < 10 {
		return 10, fmt.Errorf("not enough bytes for client id length")
	}

	// ClientID
	length := int(binary.BigEndian.Uint16(data[8:10]))
	if length == 0 {
		h.ClientID = ""
		h.TagBuffer = nil
		return 10, nil
	}
	if len(data) < 10+length {
		return 10, fmt.Errorf("not enough bytes for client id string")
	}
	h.ClientID = string(data[10 : 10+length])

	// TagBuffer
	offset := 10 + length
	if len(data) < offset+1 {
		return offset, fmt.Errorf("missing tag section in header")
	}
	tagCount := int(data[offset])
	offset++
	if len(data) < offset+tagCount {
		return offset, fmt.Errorf("not enough bytes for tag buffer")
	}
	h.TagBuffer = data[offset : offset+tagCount]
	offset += tagCount

	return offset, nil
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
	buf := make([]byte, 0)
	buf = append(buf, encodeCompactString(b.ClientID)...)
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
