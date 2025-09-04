package protocol

import (
	"encoding/binary"
	"fmt"
)

// RequestBody represents the body of a Kafka request message.
type RequestBody interface {
	Encode() []byte
	Decode([]byte) error
}

// Request represents a Kafka request message.
type Request struct {
	Size      int32          `json:"message_size"`
	Header    *RequestHeader `json:"header"`
	Body      RequestBody    `json:"body"`
	BodyBytes []byte         `json:"-"`
}

// NewRequest creates a new Request with the given size.
func NewRequest(size int32) *Request {
	return &Request{
		Size:   size,
		Header: NewRequestHeader(),
	}
}

// Decode decodes the request header and stores the body bytes for later processing.
func (r *Request) Decode(data []byte) error {
	if len(data) < 8 {
		return fmt.Errorf("invalid request length")
	}

	offset, err := r.Header.Decode(data)
	if err != nil {
		return err
	}

	r.BodyBytes = data[offset:]
	return nil
}

// RequestHeader represents the header of a Kafka request message.
type RequestHeader struct {
	ApiKey        int16  `json:"request_api_key"`
	ApiVersion    int16  `json:"request_api_version"`
	CorrelationID int32  `json:"correlation_id"`
	ClientID      string `json:"client_id"`
	TagBuffer     []byte `json:"tag_buffer"`
}

// NewRequestHeader creates a new RequestHeader.
func NewRequestHeader() *RequestHeader {
	return &RequestHeader{}
}

// Decode decodes the request header from the given byte slice.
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

// ResponseBody represents the body of a Kafka response message.
type ResponseBody interface {
	Encode() []byte
}

// Response represents a Kafka response message.
type Response struct {
	Size   int32           `json:"message_size"`
	Header *ResponseHeader `json:"header"`
	Body   ResponseBody    `json:"body"`
}

// NewResponse creates a new Response with the given size.
func NewResponse(correlationID int32) *Response {
	return &Response{
		Size:   0,
		Header: NewResponseHeader(correlationID),
		Body:   nil,
	}
}

// Encode encodes the response into a byte slice.
func (r *Response) Encode() []byte {
	headerBytes := r.Header.Encode()
	bodyBytes := r.Body.Encode()

	r.Size = int32(len(headerBytes) + len(bodyBytes))

	buf := make([]byte, 4+int(r.Size))

	binary.BigEndian.PutUint32(buf[0:4], uint32(r.Size))
	copy(buf[4:4+len(headerBytes)], headerBytes)
	copy(buf[4+len(headerBytes):], bodyBytes)

	return buf
}

// ResponseHeader represents the header of a Kafka response message.
type ResponseHeader struct {
	CorrelationID int32  `json:"correlation_id"`
	TagBuffer     []byte `json:"tag_buffer"`
}

// NewResponseHeader creates a new ResponseHeader.
func NewResponseHeader(correlationID int32) *ResponseHeader {
	return &ResponseHeader{
		CorrelationID: correlationID,
	}
}

// Encode encodes the response header into a byte slice.
func (h *ResponseHeader) Encode() []byte {
	buf := make([]byte, 4)

	binary.BigEndian.PutUint32(buf[0:4], uint32(h.CorrelationID))

	buf = append(buf, 0)
	buf = append(buf, h.TagBuffer...)

	return buf
}
