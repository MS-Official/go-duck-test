package messaging

import (
	"log"
	"go-duck-hybrid-test/config"
	mq "github.com/eclipse/paho.mqtt.golang"
)

var MQTTClient mq.Client

func InitMQTT(cfg *config.Config) {
	if !cfg.GoDuck.Messaging.MQTT.Enabled {
		log.Println("MQTT Messaging is disabled.")
		return
	}

	opts := mq.NewClientOptions()
	opts.AddBroker(cfg.GoDuck.Messaging.MQTT.Broker)
	opts.SetClientID(cfg.GoDuck.Messaging.MQTT.ClientID)
	
	if cfg.GoDuck.Messaging.MQTT.Username != "" {
		opts.SetUsername(cfg.GoDuck.Messaging.MQTT.Username)
		opts.SetPassword(cfg.GoDuck.Messaging.MQTT.Password)
	}

	opts.OnConnect = func(c mq.Client) {
		log.Printf("Connected to MQTT Broker: %s", cfg.GoDuck.Messaging.MQTT.Broker)
	}

	client := mq.NewClient(opts)
	if token := client.Connect(); token.Wait() && token.Error() != nil {
		log.Printf("Failed to connect to MQTT: %v", token.Error())
		return
	}

	MQTTClient = client
}
