package main

import (
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/codecrafters-io/kafka-starter-go/app/internal/broker"
	"github.com/codecrafters-io/kafka-starter-go/app/internal/cluster"
)

const (
	address = "0.0.0.0:9092"
	dataDir = "/tmp/kraft-combined-logs"
)

func main() {
	// Setup listener
	l, err := net.Listen("tcp", address)
	if err != nil {
		log.Fatalf("failed to bind to address %s: %v", address, err)
	}
	defer l.Close()

	log.Printf("kafka server listening on %s", address)

	// Initialize cluster state manager
	manager, err := cluster.NewManager(dataDir)
	if err != nil {
		log.Fatalf("failed to create cluster manager: %v", err)
	}

	// Initialize and start the broker
	broker := broker.NewBroker(l, manager)
	go broker.Start()

	// Wait for shutdown signal
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("shutdown signal received, initiating graceful shutdown...")

	// Graceful shutdown
	waitChan := make(chan struct{})
	go func() {
		defer close(waitChan)
		broker.Shutdown()
	}()

	select {
	case <-waitChan:
		log.Println("all connections finished gracefully.")
	case <-time.After(30 * time.Second):
		log.Println("timed out waiting for connections to finish.")
	}

	log.Println("server stopped.")
}
