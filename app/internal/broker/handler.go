package broker

import (
	"encoding/binary"
	"fmt"
	"io"
	"log"
	"net"

	"github.com/codecrafters-io/kafka-starter-go/app/internal/kafka/api"
	"github.com/codecrafters-io/kafka-starter-go/app/internal/kafka/protocol"
)

// HandleConnection handles an incoming Kafka protocol connection.
func (b *Broker) HandleConnection(conn net.Conn) {
	defer conn.Close()

	for {
		request, err := decodeRequest(conn)
		if err != nil {
			if err == io.EOF {
				break
			}
			log.Printf("decode error: %v", err)
			continue
		}

		response, err := b.processRequest(request)
		if err != nil {
			log.Printf("process error: %v", err)
			continue
		}

		log.Printf("request header: %+v, body: %+v", request.Header, request.Body)
		log.Printf("response header: %+v, body: %+v", response.Header, response.Body)

		encodedResponse, err := encodeResponse(response)
		if err != nil {
			log.Printf("encode error: %v", err)
			continue
		}

		_, err = conn.Write(encodedResponse)
		if err != nil {
			log.Printf("write error: %v", err)
			continue
		}
	}
}

// decodeRequest reads from the connection and decodes a Kafka request.
func decodeRequest(conn net.Conn) (*protocol.Request, error) {
	sizeBuf := make([]byte, 4)
	if _, err := io.ReadFull(conn, sizeBuf); err != nil {
		return nil, err
	}

	messageSize := int32(binary.BigEndian.Uint32(sizeBuf))
	if messageSize <= 0 {
		return nil, fmt.Errorf("invalid message size: %d", messageSize)
	}

	msgBuf := make([]byte, messageSize)
	if _, err := io.ReadFull(conn, msgBuf); err != nil {
		return nil, err
	}

	request := protocol.NewRequest(messageSize)
	if err := request.Decode(msgBuf); err != nil {
		return nil, err
	}

	return request, nil
}

// processRequest processes a Kafka request and generates an appropriate response.
func (b *Broker) processRequest(request *protocol.Request) (*protocol.Response, error) {
	response := protocol.NewResponse()

	response.Header.CorrelationID = request.Header.CorrelationID

	switch request.Header.ApiKey {
	case protocol.ApiVersionsKey:
		if request.Header.ApiVersion < 0 || request.Header.ApiVersion > 4 {
			response.Body = api.NewGenericResponseBody(35) // UNSUPPORTED_VERSION
			break
		}

		reqBody := api.NewAPIVersionsRequestBody()
		err := reqBody.Decode(request.BodyBytes)
		if err != nil {
			return nil, fmt.Errorf("error decoding ApiVersions request body: %w", err)
		}
		request.Body = reqBody
		respBody := api.NewAPIVersionsResponseBody()
		respBody.ProcessRequest(reqBody)
		response.Header.TagBuffer = nil
		response.Body = respBody
	case protocol.ApiDescribeTopicPartitionsKey:
		reqBody := api.NewDescribeTopicPartitionsRequestBody()
		err := reqBody.Decode(request.BodyBytes)
		if err != nil {
			return nil, fmt.Errorf("error decoding DescribeTopicPartitions request body: %w", err)
		}
		request.Body = reqBody
		respBody := api.NewDescribeTopicPartitionsResponseBody()
		respBody.ProcessRequest(reqBody, b.manager)
		response.Header.TagBuffer = []byte{}
		response.Body = respBody
	default:
		response.Body = api.NewGenericResponseBody(35) // UNSUPPORTED_VERSION
	}

	return response, nil
}

// encodeResponse encodes a Kafka response into bytes.
func encodeResponse(response *protocol.Response) ([]byte, error) {
	return response.Encode(), nil
}
