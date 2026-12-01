
package controllers

import (
	"context"
	"fmt"
	"net/http"
	"time"
	
	"go-duck-hybrid-test/cache"
	"go-duck-hybrid-test/internal/telemetry"
	"go-duck-hybrid-test/models"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type MeteringController struct {
	DB *gorm.DB
}

func (mc *MeteringController) SetLimit(c *gin.Context) {
	if mc.DB == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "Infrastructure DB not initialized. SaaS Metering persistence requires a SQL database."})
		return
	}
	var req struct {
		TargetType   string `json:"targetType" binding:"required"` // "user" or "role"
		TargetID     string `json:"targetId" binding:"required"`   // The UUID or the Realm Role
		APIPath      string `json:"apiPath" binding:"required"`
		TenantDB     string `json:"tenantDb" binding:"required"`
		MaxLimit     int64  `json:"maxLimit" binding:"required"`
		DurationDays int    `json:"durationDays" binding:"required"` // Duration Reset
		AutoReset    *bool  `json:"autoReset" binding:"required"`  // Paywall Lock!
	}

	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	if req.TargetType != "user" && req.TargetType != "role" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "targetType must be 'user' or 'role'"})
		return
	}

	var old models.APIUsage
	res := mc.DB.Where("target_type = ? AND target_id = ? AND api_path = ? AND tenant_db = ?", req.TargetType, req.TargetID, req.APIPath, req.TenantDB).First(&old)
	if res.Error == nil {
		mc.DB.Create(&models.APIUsageHistory{
			TargetType:   old.TargetType,
			TargetID:     old.TargetID,
			APIPath:      old.APIPath,
			TenantDB:     old.TenantDB,
			FinalUsage:   old.UsageCount,
			MaxLimit:     old.MaxLimit,
			DurationDays: old.DurationDays,
			WindowStart:  old.WindowStart,
			WindowEnd:    time.Now(),
		})
	}

	mc.DB.Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "target_type"}, {Name: "target_id"}, {Name: "api_path"}, {Name: "tenant_db"}},
		DoUpdates: clause.AssignmentColumns([]string{"max_limit", "duration_days", "auto_reset", "usage_count", "window_start"}),
	}).Create(&models.APIUsage{
		TargetType:   req.TargetType,
		TargetID:     req.TargetID,
		APIPath:      req.APIPath,
		TenantDB:     req.TenantDB,
		MaxLimit:     req.MaxLimit,
		DurationDays: req.DurationDays,
		AutoReset:    *req.AutoReset,
		UsageCount:   0,
		WindowStart:  time.Now(), // Reset the usage window explicit start date!
	})

	if cache.RedisClient != nil {
		autoResetStr := "true"
		if !*req.AutoReset {
			autoResetStr = "false"
		}

		limitKey := fmt.Sprintf("metering_limit:%s:%s:%s:%s", req.TargetType, req.TargetID, req.TenantDB, req.APIPath)
		usageKey := fmt.Sprintf("metering_usage:%s:%s:%s:%s", req.TargetType, req.TargetID, req.TenantDB, req.APIPath)
		cache.RedisClient.Set(context.Background(), limitKey, fmt.Sprintf("%d:%d:%s", req.MaxLimit, req.DurationDays, autoResetStr), 0)
		cache.RedisClient.Del(context.Background(), usageKey)
	}

	c.JSON(http.StatusOK, gin.H{"message": "Quota, Duration & Paywall Lock updated globally."})
}

func (mc *MeteringController) GetUsage(c *gin.Context) {
	if mc.DB == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "Infrastructure DB not initialized."})
		return
	}
	var usages []models.APIUsage
	mc.DB.Find(&usages)
	c.JSON(http.StatusOK, usages)
}

func (mc *MeteringController) GetHistory(c *gin.Context) {
	if mc.DB == nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "Infrastructure DB not initialized."})
		return
	}
	targetID := c.Query("targetId")
	if targetID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "targetId query parameter is required"})
		return
	}

	var history []models.APIUsageHistory
	mc.DB.Where("target_id = ?", targetID).Order("window_end desc").Find(&history)
	c.JSON(http.StatusOK, history)
}

func (mc *MeteringController) GetGoldenSignals(c *gin.Context) {
	c.JSON(http.StatusOK, telemetry.GetGlobalMetrics())
}
