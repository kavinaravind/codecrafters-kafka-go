package broker

import (
	"net"
	"sync"

	"github.com/codecrafters-io/kafka-starter-go/app/internal/cluster"
)

const maxConcurrentConnections = 1000

// Broker represents the Kafka broker, holding its state and configuration.
type Broker struct {
	listener net.Listener
	manager  *cluster.Manager
	wg       sync.WaitGroup
}

// NewBroker creates a new Broker instance.
func NewBroker(listener net.Listener, manager *cluster.Manager) *Broker {
	return &Broker{
		listener: listener,
		manager:  manager,
	}
}

// Start begins accepting and handling connections.
func (b *Broker) Start() {
	sem := make(chan struct{}, maxConcurrentConnections)

	for {
		conn, err := b.listener.Accept()
		if err != nil {
			break
		}

		sem <- struct{}{}

		b.wg.Add(1)
		go func() {
			defer b.wg.Done()
			defer func() { <-sem }()
			b.HandleConnection(conn)
		}()
	}
}

// Shutdown gracefully shuts down the broker.
func (b *Broker) Shutdown() {
	b.listener.Close()
	b.wg.Wait()
}
