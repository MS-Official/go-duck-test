
package models

import (
	"time"
)

type APIUsage struct {
	ID           uint      `gorm:"primaryKey" json:"id"`
	TargetType   string    `json:"targetType" gorm:"index:idx_target_api,unique"` // "user" or "role"
	TargetID     string    `json:"targetId" gorm:"index:idx_target_api,unique"` // KeycloakID or Role Name
	APIPath      string    `json:"apiPath" gorm:"index:idx_target_api,unique"`
	TenantDB     string    `json:"tenantDb" gorm:"index:idx_target_api,unique"`
	UsageCount   int64     `json:"usageCount"`
	MaxLimit     int64     `json:"maxLimit" gorm:"default:1000"`
	DurationDays int       `json:"durationDays" gorm:"default:30"` // Duration in Days
	AutoReset    bool      `json:"autoReset" gorm:"default:true"` // Lock them until they pay if false!
	WindowStart  time.Time `json:"windowStart"` // When did the current quota period start?
	LastAccessed time.Time `json:"lastAccessed"`
}

type APIUsageHistory struct {
	ID           uint      `gorm:"primaryKey" json:"id"`
	TargetType   string    `json:"targetType" gorm:"index:idx_hist_target_api"`
	TargetID     string    `json:"targetId" gorm:"index:idx_hist_target_api"`
	APIPath      string    `json:"apiPath" gorm:"index:idx_hist_target_api"`
	TenantDB     string    `json:"tenantDb" gorm:"index:idx_hist_target_api"`
	FinalUsage   int64     `json:"finalUsage"`
	MaxLimit     int64     `json:"maxLimit"`
	DurationDays int       `json:"durationDays"`
	WindowStart  time.Time `json:"windowStart"`
	WindowEnd    time.Time `json:"windowEnd"`
}
