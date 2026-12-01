package messaging

import (
	"log"

	"go-duck-hybrid-test/config"
	"github.com/nats-io/nats.go"
)

var NATSConn *nats.Conn

func InitNATS(cfg *config.Config) {
	if !cfg.GoDuck.Messaging.NATS.Enabled {
		log.Println("NATS Messaging is disabled.")
		return
	}

	nc, err := nats.Connect(cfg.GoDuck.Messaging.NATS.URL)
	if err != nil {
		log.Printf("Failed to connect to NATS: %v", err)
		return
	}

	log.Printf("Connected to NATS Server: %s", cfg.GoDuck.Messaging.NATS.URL)
	NATSConn = nc
}
