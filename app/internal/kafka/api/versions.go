package api

import (
	"encoding/binary"
	"fmt"

	"github.com/codecrafters-io/kafka-starter-go/app/internal/kafka/protocol"
)

type ApiVersion struct {
	ApiKey     int16
	MinVersion int16
	MaxVersion int16
}

type APIVersionsRequestBody struct {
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

	if len(data) < length {
		return fmt.Errorf("missing tag section after client software version")
	}
	b.TagBuffer = data[length:]
	return nil
}

type APIVersionsResponseBody struct {
	GenericResponseBody
	ApiVersions []ApiVersion `json:"api_versions"`
	TagBuffer   []byte       `json:"tag_buffer"`
}

func NewAPIVersionsResponseBody() *APIVersionsResponseBody {
	return &APIVersionsResponseBody{
		ApiVersions: []ApiVersion{
			{ApiKey: protocol.ApiVersionsKey, MinVersion: 0, MaxVersion: 4},
			{ApiKey: protocol.DescribeTopicPartitionsKey, MinVersion: 0, MaxVersion: 0},
		},
	}
}

func (b *APIVersionsResponseBody) ProcessRequest(request *protocol.Request) {
	// This method can be used for more complex logic based on the request in the future.
}

func (b *APIVersionsResponseBody) Encode() []byte {
	buf := make([]byte, 0, 64) // Start with a reasonable capacity

	// ErrorCode
	errBuf := make([]byte, 2)
	binary.BigEndian.PutUint16(errBuf, uint16(b.ErrorCode))
	buf = append(buf, errBuf...)

	// ApiVersions compact array length (varint, 1 byte for small N)
	buf = append(buf, byte(len(b.ApiVersions)+1))

	// ApiVersions array (each entry: ApiKey, MinVersion, MaxVersion, tag section)
	for _, version := range b.ApiVersions {
		vBuf := make([]byte, 7)
		binary.BigEndian.PutUint16(vBuf[0:2], uint16(version.ApiKey))
		binary.BigEndian.PutUint16(vBuf[2:4], uint16(version.MinVersion))
		binary.BigEndian.PutUint16(vBuf[4:6], uint16(version.MaxVersion))
		vBuf[6] = 0 // Tag section for ApiVersion struct
		buf = append(buf, vBuf...)
	}

	// ThrottleTimeMs
	throttleBuf := make([]byte, 4)
	binary.BigEndian.PutUint32(throttleBuf, uint32(b.ThrottleTimeMs))
	buf = append(buf, throttleBuf...)

	// TagBuffer for response body
	buf = append(buf, 0) // zero tagged fields
	buf = append(buf, b.TagBuffer...)

	return buf
}
