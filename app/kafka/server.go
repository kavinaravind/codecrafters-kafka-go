package kafka

import (
	"fmt"
	"io"
	"net"
)

func HandleConnection(conn net.Conn) {
	defer conn.Close()

	for {
		request, err := DecodeRequest(conn)
		if err != nil {
			if err == io.EOF {
				break
			}
			fmt.Println("decode error:", err)
			continue
		}

		response, err := ProcessRequest(request)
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
