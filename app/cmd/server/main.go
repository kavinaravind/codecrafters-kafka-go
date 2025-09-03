package main

import (
	"fmt"
	"net"
	"os"

	"github.com/codecrafters-io/kafka-starter-go/app/internal/broker"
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
		go broker.HandleConnection(conn)
	}
}
