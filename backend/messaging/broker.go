package messaging

import (
	"encoding/json"
	"fmt"
	"time"
)

type EventMessage struct {
	Action        string      `json:"action"`
	Entity        string      `json:"entity"`
	EventTime     time.Time   `json:"event_time"`
	Payload       interface{} `json:"payload"`
	PreviousValue interface{} `json:"previous_value,omitempty"`
}

func PublishEvent(topicPrefix string, tenantDB string, action string, entity string, payload interface{}, prev interface{}) {
	// 1. MQTT Engine (External Client Notifications)
	if MQTTClient != nil && MQTTClient.IsConnected() {
		msg := EventMessage{
			Action:        action,
			Entity:        entity,
			EventTime:     time.Now(),
			Payload:       payload,
			PreviousValue: prev,
		}

		data, err := json.Marshal(msg)
		if err == nil {
			topic := fmt.Sprintf("%s/%s/%s/%s", topicPrefix, tenantDB, entity, action)
			MQTTClient.Publish(topic, 0, false, data)
		}
	}

	// 2. NATS Engine (Internal Service-to-Service Streaming)
	if NATSConn != nil && NATSConn.IsConnected() {
		subject := fmt.Sprintf("events.%s.%s.%s", tenantDB, entity, action)

		msg := EventMessage{
			Action:        action,
			Entity:        entity,
			EventTime:     time.Now(),
			Payload:       payload,
			PreviousValue: prev,
		}

		data, _ := json.Marshal(msg)
		NATSConn.Publish(subject, data)
	}
}
