package api

import "encoding/binary"

// GenericResponseBody represents a generic response body structure for Kafka API responses.
type GenericResponseBody struct {
	ErrorCode      int16 `json:"error_code"`
	ThrottleTimeMs int32 `json:"throttle_time_ms"`
}

// NewGenericResponseBody creates a new GenericResponseBody instance with the provided error code.
func NewGenericResponseBody(errorCode int16) *GenericResponseBody {
	return &GenericResponseBody{
		ErrorCode: errorCode,
	}
}

// Encode encodes the GenericResponseBody into a byte slice.
func (b *GenericResponseBody) Encode() []byte {
	buf := make([]byte, 6)

	binary.BigEndian.PutUint16(buf[0:2], uint16(b.ErrorCode))
	binary.BigEndian.PutUint32(buf[2:6], uint32(b.ThrottleTimeMs))

	return buf
}
