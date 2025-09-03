package kafka

import (
	"encoding/binary"
	"fmt"
)

type APIVersionsRequestBody struct {
	GenericRequestBody
	ClientSoftwareVersion int16  `json:"client_software_version"`
	TagBuffer             []byte `json:"tag_buffer"`
}

func NewAPIVersionsRequestBody() *APIVersionsRequestBody {
	return &APIVersionsRequestBody{}
}

func (b *APIVersionsRequestBody) Encode() []byte {
	buf := make([]byte, 6+len(b.TagBuffer))

	binary.BigEndian.PutUint16(buf[0:2], uint16(b.ClientSoftwareVersion))
	copy(buf[2:], b.TagBuffer)

	return buf
}

func (b *APIVersionsRequestBody) Decode(data []byte) error {
	if len(data) < 6 {
		return fmt.Errorf("invalid API versions request body length")
	}

	b.ClientSoftwareVersion = int16(binary.BigEndian.Uint16(data[0:2]))
	b.TagBuffer = data[2:]

	return nil
}

type APIVersionsResponseBody struct {
	GenericResponseBody
	ApiVersions []int16 `json:"api_versions"`
	TagBuffer   []byte  `json:"tag_buffer"`
}

func NewAPIVersionsResponseBody() *APIVersionsResponseBody {
	return &APIVersionsResponseBody{}
}

func (b *APIVersionsResponseBody) ProcessRequest(request *Request) {
	b.ApiVersions = []int16{0, 4}
}

func (b *APIVersionsResponseBody) Encode() []byte {
	apiVersionsLen := len(b.ApiVersions)
	bufLen := 2 + 1 + apiVersionsLen*2 + 4 + len(b.TagBuffer)

	buf := make([]byte, bufLen)
	offset := 0

	// ErrorCode
	binary.BigEndian.PutUint16(buf[offset:offset+2], uint16(b.ErrorCode))
	offset += 2

	// ApiVersions compact array length (varint, 1 byte for small N)
	buf[offset] = byte(apiVersionsLen + 1)
	offset += 1

	// ApiVersions array
	for _, version := range b.ApiVersions {
		binary.BigEndian.PutUint16(buf[offset:offset+2], uint16(version))
		offset += 2
	}

	// ThrottleTimeMs
	binary.BigEndian.PutUint32(buf[offset:offset+4], uint32(b.ThrottleTimeMs))
	offset += 4

	// TagBuffer
	copy(buf[offset:], b.TagBuffer)

	return buf
}
