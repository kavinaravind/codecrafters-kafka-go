package kafka

import (
	"encoding/binary"
	"fmt"
)

type APIVersionsRequestBody struct {
	GenericRequestBody
	ClientSoftwareVersion string `json:"client_software_version"`
	TagBuffer             []byte `json:"tag_buffer"`
}

func NewAPIVersionsRequestBody() *APIVersionsRequestBody {
	return &APIVersionsRequestBody{}
}

func (b *APIVersionsRequestBody) Encode() []byte {
	// Encode ClientSoftwareVersion as compact string
	strBytes := []byte(b.ClientSoftwareVersion)
	length := len(strBytes) + 1
	buf := make([]byte, 0, length+1+len(b.TagBuffer))
	buf = append(buf, byte(length))
	buf = append(buf, strBytes...)
	// Tag section: always starts with a varint (1 byte) for number of tagged fields
	buf = append(buf, 0) // zero tagged fields
	buf = append(buf, b.TagBuffer...)
	return buf
}

func (b *APIVersionsRequestBody) Decode(data []byte) error {
	if len(data) < 1 {
		return fmt.Errorf("invalid API versions request body length")
	}
	length := int(data[0])
	if length == 0 {
		b.ClientSoftwareVersion = ""
		b.TagBuffer = data[1:]
		return nil
	}
	if len(data) < length {
		return fmt.Errorf("not enough bytes for client software version")
	}
	b.ClientSoftwareVersion = string(data[1:length])
	// TagBuffer starts after compact string and tag section (1 byte)
	if len(data) < length+1 {
		return fmt.Errorf("missing tag section after client software version")
	}
	b.TagBuffer = data[length+1:]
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
	switch request.Header.ApiVersion {
	case ApiVersionsKey:
		b.ApiVersions = []ApiVersion{
			{ApiKey: ApiVersionsKey, MinVersion: 0, MaxVersion: 4},
		}
	case DescribeTopicPartitionsKey:
		b.ApiVersions = []ApiVersion{
			{ApiKey: DescribeTopicPartitionsKey, MinVersion: 0, MaxVersion: 0},
		}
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
		buf[offset] = 0
		offset += 1
	}

	// ThrottleTimeMs
	binary.BigEndian.PutUint32(buf[offset:offset+4], uint32(b.ThrottleTimeMs))
	offset += 4

	// TagBuffer for response body
	buf[offset] = 0
	offset += 1
	copy(buf[offset:], b.TagBuffer)

	return buf
}
