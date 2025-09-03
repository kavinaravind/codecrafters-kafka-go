package kafka

import (
	"encoding/binary"
)

type Response struct {
	Size   int32           `json:"message_size"`
	Header *ResponseHeader `json:"header"`
	Body   []byte          `json:"body"`
}

func NewResponse(correlationID int32) *Response {
	return &Response{
		Size:   0,
		Header: NewResponseHeader(correlationID),
		Body:   make([]byte, 0),
	}
}

func (r *Response) Encode() []byte {
	r.Size = 4 + int32(len(r.Body)) // header + body

	buf := make([]byte, 4+int(r.Size)) // message_size + header + body

	binary.BigEndian.PutUint32(buf[0:4], uint32(r.Size))
	copy(buf[4:8], r.Header.Encode())
	copy(buf[8:], r.Body)

	return buf
}

type ResponseHeader struct {
	CorrelationID int32 `json:"correlation_id"`
}

func NewResponseHeader(correlationID int32) *ResponseHeader {
	return &ResponseHeader{
		CorrelationID: correlationID,
	}
}

func (h *ResponseHeader) Encode() []byte {
	buf := make([]byte, 4)

	binary.BigEndian.PutUint32(buf[0:4], uint32(h.CorrelationID))

	return buf
}

func ProcessRequest(request *Request) (*Response, error) {
	// 1) Generate base response
	response := NewResponse(request.Header.CorrelationID)

	// 2) Validate request
	if err := request.Validate(); err != nil {
		response.Body = []byte{0x00, 0x023}
		return response, nil
	}

	return response, nil
}
