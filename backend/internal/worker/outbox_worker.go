package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"
	"net/http"
	"go-duck-hybrid-test/logger"
	"go-duck-hybrid-test/models"
	"go-duck-hybrid-test/config"
	"go-duck-hybrid-test/middleware"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/schema"
)

type OutboxWorker struct {
	MasterDB *gorm.DB
	Config   *config.Config
}

func NewOutboxWorker(db *gorm.DB, cfg *config.Config) *OutboxWorker {
	return &OutboxWorker{MasterDB: db, Config: cfg}
}

func (w *OutboxWorker) Start(ctx context.Context) {
	ticker := time.NewTicker(10 * time.Second) // Poll every 10 seconds
	logger.Info("Distributed Outbox (Saga Consistency) Worker started")

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			w.processOutbox()
		}
	}
}

func (w *OutboxWorker) processOutbox() {
	if !w.Config.GoDuck.Multitenancy.Enabled {
		return
	}

	// 1. Identify all managed silos
	var siloMappings []models.TenantRole
	if err := w.MasterDB.Find(&siloMappings).Error; err != nil {
		return
	}

	mgr := middleware.GetTenantManager(w.MasterDB, w.Config)

	// 2. Poll each silo for pending outbox items originated there
	for _, mapping := range siloMappings {
		srcDB, err := mgr.GetDB(mapping.DBName)
		if err != nil {
			continue
		}

		var pending []models.DistributedOutbox
		if err := srcDB.Limit(50).Where("status = ? AND retry_count < 5", "PENDING").Find(&pending).Error; err != nil {
			continue
		}

		for _, item := range pending {
			// Resolve Target DB Name
			var targetMapping models.TenantRole
			if err := w.MasterDB.Where("role_name = ?", item.TargetSilo).First(&targetMapping).Error; err != nil {
				w.markFailed(srcDB, &item, "Silo resolution failed: "+err.Error())
				continue
			}

			targetDB, err := mgr.GetDB(targetMapping.DBName)
			if err != nil {
				w.markFailed(srcDB, &item, "Target DB connect failed: "+err.Error())
				continue
			}

			if err := w.relayMutation(targetDB, item); err != nil {
				w.markFailed(srcDB, &item, "Relay failed: "+err.Error())
			} else {
				w.triggerWebhooks(srcDB, item)
				srcDB.Model(&item).Update("status", "COMPLETED")
			}
		}
	}
}

func (w *OutboxWorker) triggerWebhooks(db *gorm.DB, item models.DistributedOutbox) {
	if !w.Config.GoDuck.Webhooks.Enabled {
		return
	}
	var webhooks []models.TenantWebhook
	if err := db.Where("event = ? OR event = ?", item.MutationType, "*").Find(&webhooks).Error; err != nil {
		return
	}
	for _, hook := range webhooks {
		go func(h models.TenantWebhook, payload string) {
			req, _ := http.NewRequest("POST", h.URL, strings.NewReader(payload))
			req.Header.Set("Content-Type", "application/json")
			var headers map[string]string
			if h.Headers != "" {
				json.Unmarshal([]byte(h.Headers), &headers)
				for k, v := range headers {
					req.Header.Set(k, v)
				}
			}
			client := &http.Client{Timeout: 5 * time.Second}
			for i := 0; i < w.Config.GoDuck.Webhooks.RetryLimit; i++ {
				resp, err := client.Do(req)
				if err == nil && resp.StatusCode < 400 {
					resp.Body.Close()
					break
				}
				if resp != nil {
					resp.Body.Close()
				}
				time.Sleep(1 * time.Second)
			}
		}(hook, item.Payload)
	}
}

func (w *OutboxWorker) markFailed(db *gorm.DB, item *models.DistributedOutbox, reason string) {
	db.Model(item).Updates(map[string]interface{}{
		"status":      "PENDING", // Keep pending so we can retry
		"retry_count": item.RetryCount + 1,
		"last_error":  reason,
	})
}

func (w *OutboxWorker) relayMutation(targetDB *gorm.DB, item models.DistributedOutbox) error {
	var rawData map[string]interface{}
	var data map[string]interface{}
	ns := schema.NamingStrategy{}

	if item.Payload != "" && item.MutationType != "DELETE" && item.MutationType != "BULK_CREATE" && item.MutationType != "BULK_UPDATE" && item.MutationType != "BULK_PATCH" {
		if err := json.Unmarshal([]byte(item.Payload), &rawData); err != nil {
			return fmt.Errorf("payload unmarshal failed: %v", err)
		}
		data = make(map[string]interface{})
		for k, v := range rawData {
			data[ns.ColumnName("", k)] = v
		}
	}

	table := strings.ToLower(item.EntityName)

	switch item.MutationType {
	case "CREATE":
		return targetDB.Table(table).Clauses(clause.OnConflict{DoNothing: true}).Create(data).Error
	case "UPDATE", "PATCH":
		return targetDB.Table(table).Where("id = ?", item.EntityID).Updates(data).Error
	case "DELETE":
		return targetDB.Table(table).Where("id = ?", item.EntityID).Delete(nil).Error
	case "BULK_CREATE":
		var rawList []map[string]interface{}
		json.Unmarshal([]byte(item.Payload), &rawList)
		var list []map[string]interface{}
		for _, row := range rawList {
			mappedRow := make(map[string]interface{})
			for k, v := range row {
				mappedRow[ns.ColumnName("", k)] = v
			}
			list = append(list, mappedRow)
		}
		return targetDB.Table(table).Clauses(clause.OnConflict{DoNothing: true}).Create(list).Error
	case "BULK_UPDATE", "BULK_PATCH":
		var rawList []map[string]interface{}
		json.Unmarshal([]byte(item.Payload), &rawList)
		var list []map[string]interface{}
		for _, row := range rawList {
			mappedRow := make(map[string]interface{})
			for k, v := range row {
				mappedRow[ns.ColumnName("", k)] = v
			}
			list = append(list, mappedRow)
		}
		err := targetDB.Transaction(func(tx *gorm.DB) error {
			for _, row := range list {
				id := row["id"]
				if id == nil {
					id = row["ID"]
				}
				if err := tx.Table(table).Where("id = ?", id).Updates(row).Error; err != nil {
					return err
				}
			}
			return nil
		})
		return err
	}
	return fmt.Errorf("unknown mutation type: %s", item.MutationType)
}
