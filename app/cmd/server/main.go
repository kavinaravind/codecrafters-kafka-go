package main

import (
	"log"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/codecrafters-io/kafka-starter-go/app/internal/broker"
)

const (
	address                  = "0.0.0.0:9092"
	maxConcurrentConnections = 1000
)

func main() {
	l, err := net.Listen("tcp", address)
	if err != nil {
		log.Fatalf("failed to bind to address %s: %v", address, err)
	}
	defer l.Close()

	log.Printf("kafka server listening on %s", address)

	wg := sync.WaitGroup{}
	sem := make(chan struct{}, maxConcurrentConnections)

	go func(l net.Listener, sem chan struct{}, wg *sync.WaitGroup) {
		for {
			conn, err := l.Accept()
			if err != nil {
				log.Printf("stopping accept loop: %v", err)
				return
			}

			sem <- struct{}{}

			wg.Add(1)
			go func(conn net.Conn) {
				defer wg.Done()
				defer func() { <-sem }()
				broker.HandleConnection(conn)
			}(conn)
		}
	}(l, sem, &wg)

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("shutdown signal received, initiating graceful shutdown...")

	if err := l.Close(); err != nil {
		log.Fatalf("error closing listener: %v", err)
	}

	waitChan := make(chan struct{})
	go func(ch chan struct{}) {
		defer close(ch)
		wg.Wait()
	}(waitChan)

	select {
	case <-waitChan:
		log.Println("all connections finished gracefully.")
	case <-time.After(30 * time.Second):
		log.Println("timed out waiting for connections to finish.")
	}

	log.Println("server stopped.")
}
