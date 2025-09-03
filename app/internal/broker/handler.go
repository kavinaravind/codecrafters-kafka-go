package broker

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"

	"github.com/codecrafters-io/kafka-starter-go/app/internal/kafka/api"
	"github.com/codecrafters-io/kafka-starter-go/app/internal/kafka/protocol"
)

func HandleConnection(conn net.Conn) {
	defer conn.Close()

	for {
		request, err := decodeRequest(conn)
		if err != nil {
			if err == io.EOF {
				break
			}
			fmt.Println("decode error:", err)
			continue
		}

		response, err := processRequest(request)
		if err != nil {
			fmt.Println("process error:", err)
			continue
		}

		_, err = conn.Write(response.Encode())
		if err != nil {
			fmt.Println("write error:", err)
			continue
		}
	}
}

func decodeRequest(conn net.Conn) (*protocol.Request, error) {
	sizeBuf := make([]byte, 4)
	if _, err := io.ReadFull(conn, sizeBuf); err != nil {
		return nil, err
	}

	messageSize := int32(binary.BigEndian.Uint32(sizeBuf))
	if messageSize <= 0 {
		return nil, fmt.Errorf("invalid message size: %d", messageSize)
	}

	request := protocol.NewRequest(messageSize)

	msgBuf := make([]byte, messageSize)
	if _, err := io.ReadFull(conn, msgBuf); err != nil {
		return nil, err
	}

	if err := request.Decode(msgBuf); err != nil {
		return nil, err
	}

	return request, nil
}

func processRequest(request *protocol.Request) (*protocol.Response, error) {
	response := protocol.NewResponse()
	response.Header.CorrelationID = request.Header.CorrelationID

	switch request.Header.ApiKey {
	case protocol.ApiVersionsKey:
		reqBody := api.NewAPIVersionsRequestBody()
		if err := reqBody.Decode(request.BodyBytes); err != nil {
			return nil, fmt.Errorf("error decoding ApiVersions request body: %w", err)
		}
		request.Body = reqBody

		respBody := api.NewAPIVersionsResponseBody()
		respBody.ProcessRequest(request)
		response.Body = respBody
	case protocol.DescribeTopicPartitionsKey:
		reqBody := api.NewDescribeTopicPartitionsRequestBody()
		if err := reqBody.Decode(request.BodyBytes); err != nil {
			return nil, fmt.Errorf("error decoding DescribeTopicPartitions request body: %w", err)
		}
		request.Body = reqBody

		respBody := api.NewDescribeTopicPartitionsResponseBody()
		respBody.ProcessRequest(reqBody)
		response.Body = respBody
	default:
		response.Body = api.NewGenericResponseBody(35) // UNSUPPORTED_VERSION
	}

	return response, nil
}
