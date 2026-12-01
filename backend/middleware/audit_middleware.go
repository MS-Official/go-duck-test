
package middleware

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
	"go-duck-hybrid-test/models"
)

type auditBodyLogWriter struct {
	gin.ResponseWriter
	body *bytes.Buffer
}

func (w auditBodyLogWriter) Write(b []byte) (int, error) {
	w.body.Write(b)
	return w.ResponseWriter.Write(b)
}

func extractEntityInfoFromPath(path string) (entityName string, tableName string) {
	trimmed := strings.Trim(path, "/")
	parts := strings.Split(trimmed, "/")
	if len(parts) == 0 {
		return "", ""
	}

	rawSegment := ""
	for i, part := range parts {
		if part == "api" && i+1 < len(parts) {
			rawSegment = parts[i+1]
			break
		}
	}
	if rawSegment == "" {
		rawSegment = parts[len(parts)-1]
	}

	if rawSegment == "admin" || rawSegment == "management" || rawSegment == "system" {
		return "", ""
	}

	cleanSegment := strings.ToLower(rawSegment)
	tableName = strings.TrimSuffix(cleanSegment, "s")
	if strings.HasSuffix(cleanSegment, "ies") {
		tableName = strings.TrimSuffix(cleanSegment, "ies") + "y"
	}

	if len(tableName) > 0 {
		entityName = strings.ToUpper(tableName[:1]) + tableName[1:]
	}
	return entityName, tableName
}

func AuditMiddleware(db *gorm.DB) gin.HandlerFunc {
	return func(c *gin.Context) {
		if db == nil || c.Request.Method == http.MethodGet || c.Request.Method == http.MethodOptions {
			c.Next()
			return
		}

		var bodyBytes []byte
		if c.Request.Body != nil {
			bodyBytes, _ = io.ReadAll(c.Request.Body)
			c.Request.Body = io.NopCloser(bytes.NewBuffer(bodyBytes))
		}

		method := c.Request.Method
		path := c.Request.URL.Path

		action := "UPDATE"
		if method == http.MethodPost {
			action = "CREATE"
		} else if method == http.MethodDelete {
			action = "DELETE"
		}

		userEmail, _ := c.Get("UserEmail")
		emailStr := "anonymous"
		if email, ok := userEmail.(string); ok && email != "" {
			emailStr = email
		}

		keycloakId, _ := c.Get("KeycloakID")
		kidStr := ""
		if kid, ok := keycloakId.(string); ok {
			kidStr = kid
		}

		clientIP := c.ClientIP()

		tenantStr := ""
		if resolvedDB, ok := c.Get("resolvedDB"); ok {
			if rdb, ok := resolvedDB.(string); ok {
				tenantStr = rdb
			}
		}
		if tenantStr == "" {
			if primaryRole, ok := c.Get("primaryRole"); ok {
				if pr, ok := primaryRole.(string); ok {
					tenantStr = pr
				}
			}
		}

		entityID := c.Param("id")
		if entityID == "" {
			entityID = c.Query("id")
		}

		entityName, tableName := extractEntityInfoFromPath(path)

		var entityDB *gorm.DB
		if conn, exists := c.Get("tenantDBConn"); exists {
			if gdb, ok := conn.(*gorm.DB); ok {
				entityDB = gdb
			}
		}
		if entityDB == nil {
			if conn, exists := c.Get("tenantDB"); exists {
				if gdb, ok := conn.(*gorm.DB); ok {
					entityDB = gdb
				}
			}
		}
		if entityDB == nil {
			entityDB = db
		}

		// Asynchronously fetch previous value before mutation to avoid blocking TTFB
		previousValueChan := make(chan string, 1)
		if (action == "UPDATE" || action == "DELETE") && tableName != "" && entityID != "" {
			go func() {
				var oldData map[string]interface{}
				if err := entityDB.Table(tableName).Where("id = ?", entityID).Take(&oldData).Error; err == nil {
					oldBytes, _ := json.Marshal(oldData)
					previousValueChan <- string(oldBytes)
				} else {
					previousValueChan <- ""
				}
			}()
		} else {
			previousValueChan <- ""
		}

		blw := &auditBodyLogWriter{body: bytes.NewBufferString(""), ResponseWriter: c.Writer}
		c.Writer = blw

		c.Next()

		statusCode := c.Writer.Status()
		if statusCode >= 400 {
			return
		}

		respBodyBytes := blw.body.Bytes()

		go func(path, entityName, entityID, tenantStr, action, emailStr, kidStr, clientIP, tableName string, reqBodyBytes, respBytes []byte, targetEntityDB, targetMasterDB *gorm.DB) {
			previousValue := <-previousValueChan

			var newValue string
			if action == "UPDATE" && tableName != "" && entityID != "" {
				var newData map[string]interface{}
				if err := targetEntityDB.Table(tableName).Where("id = ?", entityID).Take(&newData).Error; err == nil {
					newBytes, _ := json.Marshal(newData)
					newValue = string(newBytes)
				} else {
					newValue = string(reqBodyBytes)
				}
			} else if action == "DELETE" {
				newValue = ""
			} else {
				newValue = string(reqBodyBytes)
			}

			if entityID == "" && len(respBytes) > 0 {
				var respMap map[string]interface{}
				if err := json.Unmarshal(respBytes, &respMap); err == nil {
					if idVal, ok := respMap["id"]; ok && idVal != nil {
						entityID = fmt.Sprintf("%v", idVal)
					} else if idVal, ok := respMap["ID"]; ok && idVal != nil {
						entityID = fmt.Sprintf("%v", idVal)
					} else if idVal, ok := respMap["_id"]; ok && idVal != nil {
						entityID = fmt.Sprintf("%v", idVal)
					}
				}
			}

			persistedEntityName := entityName
			if persistedEntityName == "" {
				persistedEntityName = path
			}

			auditEntry := models.AuditLog{
				EntityName:    persistedEntityName,
				EntityID:      entityID,
				TenantDB:      tenantStr,
				Action:        action,
				PreviousValue: previousValue,
				NewValue:      newValue,
				ModifiedBy:    emailStr,
				KeycloakID:    kidStr,
				ModifiedAt:    time.Now(),
				ClientIP:      clientIP,
			}

			if targetMasterDB != nil {
				targetMasterDB.Table("audit_log").Create(&auditEntry)
			}
			if targetEntityDB != nil && targetEntityDB != targetMasterDB {
				targetEntityDB.Table("audit_log").Create(&auditEntry)
			}
		}(path, entityName, entityID, tenantStr, action, emailStr, kidStr, clientIP, tableName, bodyBytes, respBodyBytes, entityDB, db)
	}
}
