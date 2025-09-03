package kafka

import (
	"encoding/binary"
	"fmt"
)

type Response struct {
	Size   int32           `json:"message_size"`
	Header *ResponseHeader `json:"header"`
	Body   ResponseBody    `json:"body"`
}

func NewResponse() *Response {
	return &Response{
		Size:   0,
		Header: NewResponseHeader(),
		Body:   nil,
	}
}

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

type ResponseHeader struct {
	CorrelationID int32  `json:"correlation_id"`
	TagBuffer     []byte `json:"tag_buffer"`
}

func NewResponseHeader() *ResponseHeader {
	return &ResponseHeader{}
}

func (h *ResponseHeader) Encode() []byte {
	buf := make([]byte, 4)

	binary.BigEndian.PutUint32(buf[0:4], uint32(h.CorrelationID))

	buf = append(buf, 0)
	buf = append(buf, h.TagBuffer...)

	return buf
}

type ResponseBody interface {
	Encode() []byte
}

type GenericResponseBody struct {
	ErrorCode      int16 `json:"error_code"`
	ThrottleTimeMs int32 `json:"throttle_time_ms"`
}

func NewGenericResponseBody(errorCode int16) *GenericResponseBody {
	return &GenericResponseBody{
		ErrorCode: errorCode,
	}
}

func (b *GenericResponseBody) Encode() []byte {
	buf := make([]byte, 6)
	binary.BigEndian.PutUint16(buf[0:2], uint16(b.ErrorCode))
	binary.BigEndian.PutUint32(buf[2:6], uint32(b.ThrottleTimeMs))
	return buf
}

func ProcessRequest(request *Request) (*Response, error) {
	// 1) Generate base response
	response := NewResponse()

	// 2) Set response header fields
	response.Header.CorrelationID = request.Header.CorrelationID

	fmt.Printf("Request Header: %+v\n", request.Header)
	fmt.Printf("Request Body: %+v\n", request.Body)

	// 3) Determine response body type
	switch {
	case request.Header.ApiKey == ApiVersionsKey && request.Header.ApiVersion == 4:
		body := NewAPIVersionsResponseBody()
		body.ProcessRequest(request)
		response.Body = body
	case request.Header.ApiKey == DescribeTopicPartitionsKey && request.Header.ApiVersion == 0:
		body := NewDescribeTopicPartitionsResponseBody()
		body.ProcessRequest(request)
		response.Body = body
	default:
		response.Body = NewGenericResponseBody(35)
	}

	fmt.Printf("Response Header: %+v\n", request.Header)
	fmt.Printf("Response Body: %+v\n", request.Body)

	return response, nil
}
