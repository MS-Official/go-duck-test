
package middleware

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"go-duck-hybrid-test/cache"
	"go-duck-hybrid-test/models"
)

var meterCtx = context.Background()

func MeteringMiddleware(db *gorm.DB) gin.HandlerFunc {
	return func(c *gin.Context) {
		keycloakId, exists := c.Get("KeycloakID")
		if !exists {
			c.Next()
			return
		}
		userID := keycloakId.(string)

		rolesList := []string{}
		if roles, exists := c.Get("UserRoles"); exists {
			for _, r := range roles.([]interface{}) {
				roleStr := r.(string)
				rolesList = append(rolesList, roleStr)
				
				// Bypass metering entirely for Super Admins
				if roleStr == "ROLE_SUPER_ADMIN" {
					c.Next()
					return
				}
			}
		}

		tenant, _ := c.Get("tenantDB")
		tenantStr := fmt.Sprintf("%v", tenant)
		path := c.Request.URL.Path

		if cache.RedisClient != nil {
			var targetType, targetID, limitStr string
			
			// 1. Try Specific User Limit
			userLimitKey := fmt.Sprintf("metering_limit:user:%s:%s:%s", userID, tenantStr, path)
			limitStr, _ = cache.RedisClient.Get(meterCtx, userLimitKey).Result()
			if limitStr != "" {
				targetType = "user"
				targetID = userID
			}

			// 2. Try Role Limit (First match wins)
			if targetType == "" {
				for _, role := range rolesList {
					roleLimitKey := fmt.Sprintf("metering_limit:role:%s:%s:%s", role, tenantStr, path)
					limitStr, _ = cache.RedisClient.Get(meterCtx, roleLimitKey).Result()
					if limitStr != "" {
						targetType = "role"
						targetID = role
						break
					}
				}
			}

			restoredActiveWindow := false
			
			// 3. Fallback: Parse from Database
			if db != nil && targetType == "" {
				var usage models.APIUsage
				
				query := db.Where("api_path = ? AND tenant_db = ?", path, tenantStr)
				if len(rolesList) > 0 {
					query = query.Where("(target_type = 'user' AND target_id = ?) OR (target_type = 'role' AND target_id IN ?)", userID, rolesList)
				} else {
					query = query.Where("target_type = 'user' AND target_id = ?", userID)
				}

				// 'user' > 'role' alphabetically, so DESC prioritizes specific user overrides over generic role limits
				result := query.Order("target_type DESC").First(&usage)
				
				if result.Error == nil {
					targetType = usage.TargetType
					targetID = usage.TargetID
				}

				if targetType != "" {
					autoResetStr := "true"
					if !usage.AutoReset {
						autoResetStr = "false"
					}
					limitStr = fmt.Sprintf("%d:%d:%s", usage.MaxLimit, usage.DurationDays, autoResetStr)
					cache.RedisClient.Set(meterCtx, fmt.Sprintf("metering_limit:%s:%s:%s:%s", targetType, targetID, tenantStr, path), limitStr, 0)

					// Safely Restore Usage from DB considering AutoReset
					duration := time.Duration(usage.DurationDays) * 24 * time.Hour
					usageKey := fmt.Sprintf("metering_usage:%s:%s:%s:%s", targetType, targetID, tenantStr, path)

					// Only restore if AutoReset is disabled OR the Window is still mathematically Active!
					if !usage.AutoReset || usage.DurationDays <= 0 || !time.Now().After(usage.WindowStart.Add(duration)) {
						restoredActiveWindow = true
						if usage.AutoReset && usage.DurationDays > 0 {
							remainingTTL := time.Until(usage.WindowStart.Add(duration))
							cache.RedisClient.Set(meterCtx, usageKey, usage.UsageCount, remainingTTL)
						} else {
							cache.RedisClient.Set(meterCtx, usageKey, usage.UsageCount, 0) // No Expiry (Locked!)
						}
					}
				}
			}

			// 4. Default Limits (Per User, Unlimited (-1) requests per 30 Days, Auto Resets)
			if targetType == "" {
				targetType = "user"
				targetID = userID
				limitStr = "-1:30:true"
				cache.RedisClient.Set(meterCtx, userLimitKey, limitStr, 0)
			}

			parts := strings.Split(limitStr, ":")
			maxLimit, _ := strconv.ParseInt(parts[0], 10, 64)
			durationDays, _ := strconv.Atoi(parts[1])
			autoReset := parts[2] == "true"

			usageKey := fmt.Sprintf("metering_usage:%s:%s:%s:%s", targetType, targetID, tenantStr, path)
			currentUsage, _ := cache.RedisClient.Incr(meterCtx, usageKey).Result()

			var windowStart time.Time

			// Explicit Window tracking for absolute fresh usages in Redis
			isNewWindow := currentUsage == 1 && !restoredActiveWindow
			if isNewWindow {
				windowStart = time.Now()
				// Only set TTL if AutoReset is enabled!
				if autoReset && durationDays > 0 {
					cache.RedisClient.Expire(meterCtx, usageKey, time.Duration(durationDays)*24*time.Hour)
				}
			}

			if maxLimit > 0 && currentUsage > maxLimit {
				c.JSON(http.StatusPaymentRequired, gin.H{
					"error":       fmt.Sprintf("SaaS Quota Exceeded for %s", targetType),
					"target":      targetID,
					"limit":       maxLimit,
					"auto_reset":  autoReset,
					"current_use": currentUsage,
				})
				c.Abort()
				return
			}

			if db != nil {
				go func(tt string, tid string, p string, t string, count int64, lim int64, dur int, ar bool, isNew bool, ws time.Time) {
					if count%10 == 0 || isNew {
						if isNew {
							var old models.APIUsage
							res := db.Where("target_type = ? AND target_id = ? AND api_path = ? AND tenant_db = ?", tt, tid, p, t).First(&old)
							if res.Error == nil && old.UsageCount > 0 {
								db.Create(&models.APIUsageHistory{
									TargetType:   tt,
									TargetID:     tid,
									APIPath:      p,
									TenantDB:     t,
									FinalUsage:   old.UsageCount,
									MaxLimit:     old.MaxLimit,
									DurationDays: old.DurationDays,
									WindowStart:  old.WindowStart,
									WindowEnd:    time.Now(),
								})
							}
						}

						updateCols := []string{"usage_count", "last_accessed"}
						if isNew {
							updateCols = append(updateCols, "window_start")
						}
						db.Clauses(clause.OnConflict{
							Columns:   []clause.Column{{Name: "target_type"}, {Name: "target_id"}, {Name: "api_path"}, {Name: "tenant_db"}},
							DoUpdates: clause.AssignmentColumns(updateCols),
						}).Create(&models.APIUsage{
							TargetType:   tt,
							TargetID:     tid,
							APIPath:      p,
							TenantDB:     t,
							UsageCount:   count,
							MaxLimit:     lim,
							DurationDays: dur,
							AutoReset:    ar,
							WindowStart:  ws,
							LastAccessed: time.Now(),
						})
					}
				}(targetType, targetID, path, tenantStr, currentUsage, maxLimit, durationDays, autoReset, isNewWindow, windowStart)
			}

			c.Next()
			return
		}

		c.Next()
	}
}
