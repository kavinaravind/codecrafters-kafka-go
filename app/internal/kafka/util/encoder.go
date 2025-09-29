package util

import "encoding/binary"

// EncodeByteArray encodes a byte array with its length prefixed as a single byte.
func EncodeByteArray(arr []byte) []byte {
	buf := make([]byte, 0, len(arr)+1)

	buf = append(buf, byte(len(arr)))
	buf = append(buf, arr...)

	return buf
}

// EncodeCompactArrayLength encodes an array length as a uvarint.
// The value encoded is length + 1.
func EncodeCompactArrayLength(length int) []byte {
	val := uint32(length + 1)
	buf := make([]byte, binary.MaxVarintLen32)
	n := binary.PutUvarint(buf, uint64(val))
	return buf[:n]
}

// EncodeCompactString encodes a string with its length prefixed as a single byte.
func EncodeCompactString(s string) []byte {
	strBytes := []byte(s)
	length := len(strBytes) + 1

	buf := make([]byte, 0, length+1)
	buf = append(buf, byte(length))
	buf = append(buf, strBytes...)

	return buf
}
