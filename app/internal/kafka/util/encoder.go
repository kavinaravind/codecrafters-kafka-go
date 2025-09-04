package util

// EncodeByteArray encodes a byte array with its length prefixed as a single byte.
func EncodeByteArray(arr []byte) []byte {
	buf := make([]byte, 0, len(arr)+1)

	buf = append(buf, byte(len(arr)))
	buf = append(buf, arr...)

	return buf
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
