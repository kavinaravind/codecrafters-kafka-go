package kafka

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
)

type RequestMessage struct {
	Size   int32
	Header *Header
	Body   []byte
}

func NewRequestMessage(size int32, header *Header, body []byte) *RequestMessage {
	return &RequestMessage{
		Size:   size,
		Header: header,
		Body:   body,
	}
}

func (r *RequestMessage) Encode() []byte {
	buf := make([]byte, 4+int(r.Size))

	binary.BigEndian.PutUint32(buf[0:4], uint32(r.Size))
	copy(buf[4:12], r.Header.encode())
	copy(buf[12:], r.Body)

	return buf
}

type Header struct {
	RequestAPIKey     int16
	RequestAPIVersion int16
	CorrelationID     int32
}

func NewHeader() *Header {
	return &Header{}
}

func (h *Header) encode() []byte {
	buf := make([]byte, 8)

	binary.BigEndian.PutUint16(buf[0:2], uint16(h.RequestAPIKey))
	binary.BigEndian.PutUint16(buf[2:4], uint16(h.RequestAPIVersion))
	binary.BigEndian.PutUint32(buf[4:8], uint32(h.CorrelationID))

	return buf
}

func (h *Header) decode(data []byte) error {
	if len(data) < 8 {
		return fmt.Errorf("invalid header length")
	}

	h.RequestAPIKey = int16(binary.BigEndian.Uint16(data[0:2]))
	h.RequestAPIVersion = int16(binary.BigEndian.Uint16(data[2:4]))
	h.CorrelationID = int32(binary.BigEndian.Uint32(data[4:8]))

	return nil
}

func DecodeRequestMessage(conn net.Conn) (*RequestMessage, error) {
	sizeBuf := make([]byte, 4)
	_, err := io.ReadFull(conn, sizeBuf)
	if err != nil {
		return nil, err
	}

	messageSize := int32(binary.BigEndian.Uint32(sizeBuf))
	if messageSize <= 0 {
		return nil, fmt.Errorf("invalid message size: %d", messageSize)
	}

	msgBuf := make([]byte, messageSize)
	_, err = io.ReadFull(conn, msgBuf)
	if err != nil {
		return nil, err
	}

	header := NewHeader()
	err = header.decode(msgBuf[0:8])
	if err != nil {
		return nil, err
	}

	body := msgBuf[8:]

	return NewRequestMessage(messageSize, header, body), nil
}
