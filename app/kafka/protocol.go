package kafka

const (
	ApiVersionsKey             = 18
	DescribeTopicPartitionsKey = 75
)

func encodeByteArray(arr []byte) []byte {
	buf := make([]byte, 0, len(arr)+1)
	buf = append(buf, byte(len(arr)))
	buf = append(buf, arr...)
	return buf
}

func encodeCompactString(s string) []byte {
	strBytes := []byte(s)
	length := len(strBytes) + 1
	buf := make([]byte, 0, length+1)
	buf = append(buf, byte(length))
	buf = append(buf, strBytes...)
	return buf
}

func encodeCompactStringArray(arr []string) []byte {
	buf := make([]byte, 0)
	buf = append(buf, byte(len(arr)+1))
	for _, s := range arr {
		buf = append(buf, encodeCompactString(s)...)
	}
	return buf
}
