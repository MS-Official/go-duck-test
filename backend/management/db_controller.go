
package management

import (
	"fmt"
	"net/http"
	"strings"
	"go-duck-hybrid-test/cache"
	"go-duck-hybrid-test/config"
	"go-duck-hybrid-test/middleware"
    "go-duck-hybrid-test/models"

	"github.com/gin-gonic/gin"
    "github.com/google/uuid"
	"gorm.io/gorm"
)

type DatabaseRequest struct {
	TenantID  string `json:"tenantId" form:"tenantId"`
	RoleName  string `json:"roleName" form:"roleName" binding:"required"`
	DBName    string `json:"dbName" form:"dbName" binding:"required"`
    IsPrimary bool   `json:"isPrimary" form:"isPrimary"`
}

func CreateDatabaseAndMigrate(masterDB *gorm.DB) gin.HandlerFunc {
	return func(c *gin.Context) {
		var req DatabaseRequest
		if err := c.ShouldBindJSON(&req); err != nil {
			    c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			    return
		}

		req.DBName = strings.ToLower(req.DBName)
		req.TenantID = strings.ToLower(req.TenantID)

		// 1. Ensure DB exists
        var exists int
        masterDB.Raw("SELECT 1 FROM pg_database WHERE datname = ?", req.DBName).Scan(&exists)
        if exists == 0 {
		    masterDB.Exec(fmt.Sprintf("CREATE DATABASE \"%s\"", req.DBName))
        }

		// 2. Clear other primary flags for this role if setting new primary
        if req.IsPrimary {
            masterDB.Model(&models.TenantRole{}).Where("LOWER(role_name) = LOWER(?)", req.RoleName).Update("is_primary", false)
        }

		// 3. Upsert mapping
        var existing models.TenantRole
        isPrimary := req.IsPrimary
        var count int64
        masterDB.Model(&models.TenantRole{}).Where("LOWER(role_name) = LOWER(?)", req.RoleName).Count(&count)
        if count == 0 {
            isPrimary = true
        }

        tenantID := req.TenantID
        if tenantID == "" {
            tenantID = uuid.New().String()
        }

        if err := masterDB.Where("LOWER(role_name) = LOWER(?) AND db_name = ?", req.RoleName, req.DBName).First(&existing).Error; err == nil {
            if count <= 1 {
                isPrimary = true
            }
            existing.IsPrimary = isPrimary
            if req.TenantID != "" {
                existing.TenantID = req.TenantID
            }
            if saveErr := masterDB.Save(&existing).Error; saveErr != nil {
                c.JSON(http.StatusInternalServerError, gin.H{"error": fmt.Sprintf("Failed to update role silo: %v", saveErr)})
                return
            }
            tenantID = existing.TenantID
        } else {
            if createErr := masterDB.Create(&models.TenantRole{
                TenantID:  tenantID,
                RoleName:  req.RoleName,
                DBName:    req.DBName,
                IsPrimary: isPrimary,
            }).Error; createErr != nil {
                c.JSON(http.StatusInternalServerError, gin.H{"error": fmt.Sprintf("Failed to provision role silo: %v", createErr)})
                return
            }
        }

		// 4. Migrate.
		//
		// GetDB dials the silo and brings its schema up to date as part of first
		// use, so no separate migration call is needed here. If that fails the
		// silo is not usable, and reporting success would hand the caller a
		// tenant that errors on every subsequent request.
		appConfig, _ := config.LoadConfig()
		mgr := middleware.GetTenantManager(masterDB, appConfig)

        // Clear before the readiness check: the mapping rows above are already
        // committed, so returning early without invalidating would leave the
        // routing cache serving the pre-write silo until its TTL expires.
        cache.ClearPattern("tenant_roles*")

        if _, err := mgr.GetDB(req.DBName); err != nil {
            c.JSON(http.StatusInternalServerError, gin.H{"error": fmt.Sprintf("Role mapping saved, but silo %s could not be prepared: %v", req.DBName, err)})
            return
        }

		c.JSON(http.StatusOK, gin.H{"message": "Role silo assigned successfully", "role": req.RoleName, "tenantId": tenantID, "primary": isPrimary})
	}
}

func GetMySilos(masterDB *gorm.DB) gin.HandlerFunc {
	return func(c *gin.Context) {
		userRoles, _ := c.Get("UserRoles")
		roles, ok := userRoles.([]interface{})
		if !ok {
			c.JSON(http.StatusUnauthorized, gin.H{"error": "Unauthorized"})
			return
		}

		var lowerRoles []string
		for _, r := range roles {
			lowerRoles = append(lowerRoles, strings.ToLower(fmt.Sprintf("%v", r)))
		}

		var mappings []models.TenantRole
		masterDB.Where("LOWER(role_name) IN ?", lowerRoles).Find(&mappings)

		appConfig, _ := config.LoadConfig()
		hideDBNames := appConfig.GoDuck.Multitenancy.HideSiloNames

		type SiloInfo struct {
			TenantID  string `json:"tenantId"`
			RoleName  string `json:"roleName"`
			DBName    string `json:"dbName,omitempty"`
			IsPrimary bool   `json:"isPrimary"`
		}

		var result []SiloInfo
		for _, m := range mappings {
			info := SiloInfo{
				TenantID:  m.TenantID,
				RoleName:  m.RoleName,
				IsPrimary: m.IsPrimary,
			}
			if !hideDBNames {
				info.DBName = m.DBName
			}
			result = append(result, info)
		}

		c.JSON(http.StatusOK, result)
	}
}

// ListTenantProvisions returns all rows from the tenant_roles provision table (SuperAdmin only).
// GET /management/tenant/provisions
func ListTenantProvisions(masterDB *gorm.DB) gin.HandlerFunc {
	return func(c *gin.Context) {
		var mappings []models.TenantRole
		query := masterDB.Order("id ASC")

		if tenantID := c.Query("tenantId"); tenantID != "" {
			query = query.Where("LOWER(tenant_id) = LOWER(?)", tenantID)
		}
		if roleName := c.Query("roleName"); roleName != "" {
			query = query.Where("LOWER(role_name) = LOWER(?)", roleName)
		}
		if dbName := c.Query("dbName"); dbName != "" {
			query = query.Where("LOWER(db_name) = LOWER(?)", dbName)
		}

		if err := query.Find(&mappings).Error; err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": fmt.Sprintf("Failed to fetch tenant provisions: %v", err)})
			return
		}

		c.JSON(http.StatusOK, gin.H{
			"total":      len(mappings),
			"provisions": mappings,
		})
	}
}
