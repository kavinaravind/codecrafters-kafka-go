package main

import "encoding/binary"

type KafkaResponseMessage struct {
	messageSize int32
	header     *KafkaHeader
}

func NewKafkaResponseMessage(messageSize int32, header *KafkaHeader) *KafkaResponseMessage {
	return &KafkaResponseMessage{
		messageSize: messageSize,
		header:     header,
	}
}

func (k *KafkaResponseMessage) encode() []byte {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint32(buf[0:4], uint32(k.messageSize))
	copy(buf[4:8], k.header.encode())
	return buf
}

type KafkaHeader struct {
	correlationID int32
}

func NewKafkaHeader(correlationID int32) *KafkaHeader {
	return &KafkaHeader{
		correlationID: correlationID,
	}
}

func (h *KafkaHeader) encode() []byte {
	buf := make([]byte, 4)
	binary.BigEndian.PutUint32(buf, uint32(h.correlationID))
	return buf
}
