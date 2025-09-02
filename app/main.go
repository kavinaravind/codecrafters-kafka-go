package main

import (
	"fmt"
	"io"
	"net"
	"os"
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
		n, err := conn.Read(make([]byte, 1024))
		if err == io.EOF {
			break
		}
		must(err)

		kafkaHeader := NewKafkaHeader(7)
		kafkaResponse := NewKafkaResponseMessage(int32(n), kafkaHeader)

		_, err = conn.Write(kafkaResponse.encode())
		must(err)
	}
}

func must(err error) {
	if err != nil {
		fmt.Println("error: ", err.Error())
		os.Exit(1)
	}
}
