package api

import (
	"encoding/binary"
	"fmt"

	"github.com/codecrafters-io/kafka-starter-go/app/internal/kafka/protocol"
	"github.com/codecrafters-io/kafka-starter-go/app/internal/kafka/util"
)

// APIVersionsRequestBody represents the request body for the APIVersions Kafka API.
type APIVersionsRequestBody struct {
	ClientID              string `json:"client_id"`
	ClientSoftwareVersion string `json:"client_software_version"`
	TagBuffer             []byte `json:"tag_buffer"`
}

// NewAPIVersionsRequestBody creates a new APIVersionsRequestBody instance.
func NewAPIVersionsRequestBody() *APIVersionsRequestBody {
	return &APIVersionsRequestBody{}
}

// Encode encodes the APIVersionsRequestBody into a byte slice.
func (b *APIVersionsRequestBody) Encode() []byte {
	// ClientID
	buf := util.EncodeCompactString(b.ClientID)

	// ClientSoftwareVersion
	buf = append(buf, util.EncodeCompactString(b.ClientSoftwareVersion)...)

	// TagBuffer
	buf = append(buf, 0) // zero tagged fields
	buf = append(buf, b.TagBuffer...)

	return buf
}

// Decode decodes the byte slice into the APIVersionsRequestBody.
func (b *APIVersionsRequestBody) Decode(data []byte) error {
	offset := 0

	// ClientID
	if len(data) < offset+1 {
		return fmt.Errorf("not enough data for client id length")
	}
	stringLen := int(data[offset]) - 1
	offset++

	if stringLen >= 0 {
		if len(data) < offset+stringLen {
			return fmt.Errorf("not enough data for client id string")
		}
		b.ClientID = string(data[offset : offset+stringLen])
		offset += stringLen
	} // stringLen == -1 is a null string, ClientID is already ""

	// ClientSoftwareVersion
	if len(data) < offset+1 {
		return fmt.Errorf("not enough data for client software version length")
	}
	stringLen = int(data[offset]) - 1
	offset++

	if stringLen >= 0 {
		if len(data) < offset+stringLen {
			return fmt.Errorf("not enough data for client software version string")
		}
		b.ClientSoftwareVersion = string(data[offset : offset+stringLen])
		offset += stringLen
	}

	if len(data) > offset {
		// The rest of the data is the TagBuffer. It starts with a uvarint for the number of tags.
		// If num_tags is 0, the client sends a single byte `0x00`.
		numTags := data[offset] // Simplified uvarint read
		if numTags == 0 {
			b.TagBuffer = nil
		} else {
			b.TagBuffer = data[offset:]
		}
	}
	return nil
}

// ApiVersion represents a single API version entry in the ApiVersions response.
type ApiVersion struct {
	ApiKey     int16
	MinVersion int16
	MaxVersion int16
}

// APIVersionsResponseBody represents the response body for the APIVersions Kafka API.
type APIVersionsResponseBody struct {
	ErrorCode      int16        `json:"error_code"`
	ApiVersions    []ApiVersion `json:"api_versions"`
	ThrottleTimeMs int32        `json:"throttle_time_ms"`
	TagBuffer      []byte       `json:"tag_buffer"`
}

// NewAPIVersionsResponseBody creates a new APIVersionsResponseBody instance with default supported versions.
func NewAPIVersionsResponseBody() *APIVersionsResponseBody {
	return &APIVersionsResponseBody{}
}

// ProcessRequest processes the APIVersions request and populates the response body.
func (b *APIVersionsResponseBody) ProcessRequest(request *APIVersionsRequestBody) {
	b.ApiVersions = []ApiVersion{
		{ApiKey: protocol.ApiVersionsKey, MinVersion: 0, MaxVersion: 4},
		{ApiKey: protocol.ApiDescribeTopicPartitionsKey, MinVersion: 0, MaxVersion: 0},
	}
}

// Encode encodes the APIVersionsResponseBody into a byte slice.
func (b *APIVersionsResponseBody) Encode() []byte {
	buf := make([]byte, 0, 64)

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
