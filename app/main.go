package main

import (
	"fmt"
	"io"
	"net"
	"os"

	"github.com/codecrafters-io/kafka-starter-go/app/kafka"
)

func main() {
	l, err := net.Listen("tcp", "0.0.0.0:9092")
	must(err)
	defer l.Close()

	for {
		conn, err := l.Accept()
		must(err)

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
			must(err)
		}

		_, err = conn.Write(request.Encode())
		must(err)
	}
}

func must(err error) {
	if err != nil {
		fmt.Println("error: ", err.Error())
		os.Exit(1)
	}
}
