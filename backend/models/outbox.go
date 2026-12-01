package models

import (
	"time"
)

type DistributedOutbox struct {
	ID           uint      `gorm:"primaryKey" json:"id"`
	MutationType string    `json:"mutationType"` // CREATE, UPDATE, PATCH, DELETE, BULK_CREATE, etc.
	EntityName   string    `json:"entityName"`
	EntityID     string    `json:"entityId"`
	Payload      string    `json:"payload" gorm:"type:text"`
	TargetSilo   string    `json:"targetSilo"`     // Which role/silo to sync to
	SourceSilo   string    `json:"sourceSilo"`     // Which role/silo originated this
	Status       string    `json:"status" gorm:"default:'PENDING'"` // PENDING, COMPLETED, FAILED
	RetryCount   int       `json:"retryCount" gorm:"default:0"`
	LastError    string    `json:"lastError"`
	CreatedAt    time.Time `json:"createdAt"`
	UpdatedAt    time.Time `json:"updatedAt"`
}

type TenantWebhook struct {
	ID        uint      `gorm:"primaryKey" json:"id"`
	URL       string    `json:"url"`
	Event     string    `json:"event"` // CREATE, UPDATE, DELETE, *
	Headers   string    `json:"headers" gorm:"type:text"` // JSON encoded map
	CreatedAt time.Time `json:"createdAt"`
}
