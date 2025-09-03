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
	// Tag section: always starts with a varint (1 byte) for number of tagged fields
	tagSectionLen := 1 + len(b.TagBuffer)
	buf := make([]byte, 2+tagSectionLen)

	binary.BigEndian.PutUint16(buf[0:2], uint16(b.ClientSoftwareVersion))
	buf[2] = 0 // zero tagged fields
	copy(buf[3:], b.TagBuffer)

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

type ApiVersion struct {
	ApiKey     int16
	MinVersion int16
	MaxVersion int16
}

type APIVersionsResponseBody struct {
	GenericResponseBody
	ApiVersions []ApiVersion `json:"api_versions"`
	TagBuffer   []byte       `json:"tag_buffer"`
}

func NewAPIVersionsResponseBody() *APIVersionsResponseBody {
	return &APIVersionsResponseBody{}
}

func (b *APIVersionsResponseBody) ProcessRequest(request *Request) {
	b.ApiVersions = []ApiVersion{
		{ApiKey: ApiVersionsKey, MinVersion: 0, MaxVersion: 4},
	}
}

func (b *APIVersionsResponseBody) Encode() []byte {
	apiVersionsLen := len(b.ApiVersions)
	// Each ApiVersion: 2+2+2+1 = 7 bytes (last byte is tag section)
	tagSectionLen := 1 + len(b.TagBuffer)
	bufLen := 2 + 1 + apiVersionsLen*7 + 4 + tagSectionLen

	buf := make([]byte, bufLen)
	offset := 0

	// ErrorCode
	binary.BigEndian.PutUint16(buf[offset:offset+2], uint16(b.ErrorCode))
	offset += 2

	// ApiVersions compact array length (varint, 1 byte for small N)
	buf[offset] = byte(apiVersionsLen + 1)
	offset += 1

	// ApiVersions array (each entry: ApiKey, MinVersion, MaxVersion, tag section)
	for _, version := range b.ApiVersions {
		binary.BigEndian.PutUint16(buf[offset:offset+2], uint16(version.ApiKey))
		offset += 2
		binary.BigEndian.PutUint16(buf[offset:offset+2], uint16(version.MinVersion))
		offset += 2
		binary.BigEndian.PutUint16(buf[offset:offset+2], uint16(version.MaxVersion))
		offset += 2
		buf[offset] = 0 // tag section: zero tagged fields
		offset += 1
	}

	// ThrottleTimeMs
	binary.BigEndian.PutUint32(buf[offset:offset+4], uint32(b.ThrottleTimeMs))
	offset += 4

	// TagBuffer for response body
	buf[offset] = 0 // tag section: zero tagged fields for body
	offset += 1
	copy(buf[offset:], b.TagBuffer)

	return buf
}
