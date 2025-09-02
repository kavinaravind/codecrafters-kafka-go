package main

import (
	"fmt"
	"io"
	"net"
	"os"

	"github.com/codecrafters-io/kafka-starter-go/app/kafka"
)

const address = "0.0.0.0:9092"

func main() {
	l, err := net.Listen("tcp", address)
	if err != nil {
		fmt.Println("error: ", err.Error())
		os.Exit(1)
	}
	defer l.Close()

	for {
		conn, err := l.Accept()
		if err != nil {
			fmt.Println("accept error:", err)
			continue
		}
		go handleConnection(conn)
	}
}

func handleConnection(conn net.Conn) {
	defer conn.Close()

	for {
		request, err := kafka.DecodeRequestMessage(conn)
		if err != nil {
			if err == io.EOF {
				break
			}
			fmt.Println("decode error:", err)
			continue
		}

		_, err = conn.Write(request.Encode())
		if err != nil {
			fmt.Println("write error:", err)
			continue
		}
	}
}
