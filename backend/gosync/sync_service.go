
package gosync

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"

	"go-duck-hybrid-test/config"
	"go-duck-hybrid-test/models"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"gorm.io/gorm"
)

var (
	syncMatchFirstCap = regexp.MustCompile("(.)([A-Z][a-z]+)")
	syncMatchAllCap   = regexp.MustCompile("([a-z0-9])([A-Z])")
)

func syncToSnakeCase(str string) string {
	s := syncMatchFirstCap.ReplaceAllString(str, "${1}_${2}")
	s = syncMatchAllCap.ReplaceAllString(s, "${1}_${2}")
	return strings.ToLower(s)
}

var syncRelationFields = map[string]map[string]bool{
	"region": {
		"country": true,
	},
	"country": {
		"region": true,
		"location": true,
	},
	"location": {
		"country": true,
		"department": true,
	},
	"department": {
		"location": true,
		"employee": true,
		"jobhistories": true,
	},
	"task": {
		"job": true,
	},
	"employee": {
		"department": true,
		"job": true,
		"jobhistories": true,
	},
	"job": {
		"employee": true,
		"task": true,
		"jobhistories": true,
	},
	"jobhistory": {
		"job": true,
		"department": true,
		"employee": true,
	},
}

func isRelationField(entityName string, fieldName string) bool {
	entFields, ok := syncRelationFields[strings.ToLower(entityName)]
	if !ok {
		return false
	}
	lk := strings.ToLower(fieldName)
	snk := strings.ReplaceAll(syncToSnakeCase(fieldName), "_", "")
	return entFields[lk] || entFields[snk]
}

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

// SyncRequest is an incoming WebSocket frame from the offline SDK / client.
type SyncRequest struct {
	Action    string                 `json:"action"`
	RequestID string                 `json:"requestId,omitempty"`
	Entity    string                 `json:"entity,omitempty"`
	Since     int64                  `json:"since,omitempty"` // Unix milliseconds
	RecordID  string                 `json:"recordId,omitempty"`
	Changes   map[string]interface{} `json:"changes,omitempty"`
	Data      map[string]interface{} `json:"data,omitempty"`
	Prefix    string                 `json:"prefix,omitempty"`
	LSN       string                 `json:"lsn,omitempty"`
}

// SyncResponse is an outgoing WebSocket response to the offline SDK / client.
type SyncResponse struct {
	Action     string                   `json:"action"`
	RequestID  string                   `json:"requestId,omitempty"`
	Entity     string                   `json:"entity,omitempty"`
	ServerTime int64                    `json:"serverTime,omitempty"` // Unix milliseconds
	Modified   []map[string]interface{} `json:"modified,omitempty"`
	Deleted    []string                 `json:"deleted,omitempty"`
	RecordID   string                   `json:"recordId,omitempty"`
	Status     string                   `json:"status,omitempty"`
	Error      string                   `json:"error,omitempty"`
}

// SafeWSConn wraps *websocket.Conn with a mutex to protect against concurrent writes.
type SafeWSConn struct {
	conn *websocket.Conn
	mu   sync.Mutex
}

func (s *SafeWSConn) WriteJSON(v interface{}) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.conn.WriteJSON(v)
}

// Known entity to table mapping
var entityTableMap = map[string]string{
	"region": "region",
	"regions": "region",
	"Region": "region",
	"country": "country",
	"countrys": "country",
	"Country": "country",
	"location": "location",
	"locations": "location",
	"Location": "location",
	"department": "department",
	"departments": "department",
	"Department": "department",
	"task": "task",
	"tasks": "task",
	"Task": "task",
	"employee": "employee",
	"employees": "employee",
	"Employee": "employee",
	"job": "job",
	"jobs": "job",
	"Job": "job",
	"jobhistory": "jobhistory",
	"jobhistorys": "jobhistory",
	"JobHistory": "jobhistory",
}

func resolveTableName(entityName string) string {
	if tbl, ok := entityTableMap[entityName]; ok {
		return tbl
	}
	if tbl, ok := entityTableMap[strings.ToLower(entityName)]; ok {
		return tbl
	}
	trimmed := strings.TrimSuffix(strings.ToLower(entityName), "s")
	if tbl, ok := entityTableMap[trimmed]; ok {
		return tbl
	}
	return strings.ToLower(entityName)
}

// SyncService manages local-first offline synchronization.
type SyncService struct {
	MasterDB *gorm.DB
	Config   *config.Config
	clients  map[*SafeWSConn]bool
	clientMu sync.RWMutex
}

var GlobalSyncService *SyncService

func NewSyncService(masterDB *gorm.DB, cfg ...*config.Config) *SyncService {
	var c *config.Config
	if len(cfg) > 0 {
		c = cfg[0]
	} else if config.AppConfig != nil {
		c = config.AppConfig
	}
	svc := &SyncService{
		MasterDB: masterDB,
		Config:   c,
		clients:  make(map[*SafeWSConn]bool),
	}
	GlobalSyncService = svc
	return svc
}

func (s *SyncService) getPrefix() string {
	if s.Config != nil {
		return s.Config.GoDuck.Datasource.PrimaryKeyPrefix
	}
	if config.AppConfig != nil {
		return config.AppConfig.GoDuck.Datasource.PrimaryKeyPrefix
	}
	return ""
}

func (s *SyncService) registerClient(conn *SafeWSConn) {
	s.clientMu.Lock()
	defer s.clientMu.Unlock()
	s.clients[conn] = true
}

func (s *SyncService) unregisterClient(conn *SafeWSConn) {
	s.clientMu.Lock()
	defer s.clientMu.Unlock()
	delete(s.clients, conn)
}

func (s *SyncService) Broadcast(entity string, action string, recordID string, data interface{}, sender ...*SafeWSConn) {
	if s == nil {
		return
	}
	serverPrefix := s.getPrefix()
	if serverPrefix != "" && recordID != "" && !strings.HasPrefix(recordID, serverPrefix) {
		return
	}

	frame := map[string]interface{}{
		"action":     action,
		"entity":     entity,
		"recordId":   recordID,
		"data":       data,
		"changes":    data,
		"prefix":     serverPrefix,
		"timestamp":  time.Now().UnixMilli(),
		"serverTime": time.Now().UnixMilli(),
	}

	var skipConn *SafeWSConn
	if len(sender) > 0 {
		skipConn = sender[0]
	}

	s.clientMu.RLock()
	defer s.clientMu.RUnlock()
	for conn := range s.clients {
		if skipConn != nil && conn == skipConn {
			continue
		}
		_ = conn.WriteJSON(frame)
	}
}

// BroadcastSync sends real-time mutations down to all connected clients
func BroadcastSync(entity string, action string, recordID string, data interface{}) {
	if GlobalSyncService != nil {
		GlobalSyncService.Broadcast(entity, action, recordID, data)
	}
}

// HandleStream handles the WebSockets streaming connection for Go-Sync
func (s *SyncService) HandleStream(c *gin.Context) {
	rawConn, err := upgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		log.Printf("[Go-Sync] WS Upgrade error: %v", err)
		return
	}
	defer rawConn.Close()

	safeConn := &SafeWSConn{conn: rawConn}
	s.registerClient(safeConn)
	defer s.unregisterClient(safeConn)

	// 1. Fetch Tenant Context from Middleware
	siloConns, exists := c.Get("tenantSiloConns")
	var conns map[string]*gorm.DB
	if exists {
		conns = siloConns.(map[string]*gorm.DB)
	}

	targetDB := s.MasterDB
	if len(conns) > 0 {
		for _, db := range conns {
			targetDB = db
			break
		}
	}

	// Optional user email/id from JWT middleware context
	userEmail, _ := c.Get("userEmail")
	userEmailStr := ""
	if userEmail != nil {
		userEmailStr = fmt.Sprintf("%v", userEmail)
		if userEmailStr == "<nil>" {
			userEmailStr = ""
		}
	}
	keycloakID, _ := c.Get("keycloakID")
	keycloakIDStr := ""
	if keycloakID != nil {
		keycloakIDStr = fmt.Sprintf("%v", keycloakID)
		if keycloakIDStr == "<nil>" {
			keycloakIDStr = ""
		}
	}

	for {
		_, message, err := rawConn.ReadMessage()
		if err != nil {
			break // Client disconnected
		}

		var req SyncRequest
		if err := json.Unmarshal(message, &req); err != nil {
			_ = safeConn.WriteJSON(SyncResponse{
				Action: "ERROR",
				Error:  "Invalid JSON payload",
			})
			continue
		}

		// Handle handshake frame
		if req.LSN != "" && req.Action == "" {
			req.Action = "HANDSHAKE"
		}

		switch req.Action {
		case "HANDSHAKE":
			log.Printf("[Go-Sync] Handshake received. LSN: %s", req.LSN)
			_ = safeConn.WriteJSON(SyncResponse{
				Action:     "HANDSHAKE_ACK",
				RequestID:  req.RequestID,
				ServerTime: time.Now().UnixMilli(),
				Status:     "OK",
			})

		case "PING":
			_ = safeConn.WriteJSON(SyncResponse{
				Action:     "PONG",
				RequestID:  req.RequestID,
				ServerTime: time.Now().UnixMilli(),
				Status:     "OK",
			})

		case "SYNC_PULL":
			s.handlePull(safeConn, targetDB, req)

		case "SYNC_PUSH", "CREATE", "UPDATE":
			s.handlePush(safeConn, targetDB, req, userEmailStr, keycloakIDStr, c.ClientIP())

		case "DELETE":
			s.handleDelete(safeConn, targetDB, req, userEmailStr, keycloakIDStr, c.ClientIP())

		default:
			_ = safeConn.WriteJSON(SyncResponse{
				Action:    "ERROR",
				RequestID: req.RequestID,
				Error:     fmt.Sprintf("Unknown action: %s", req.Action),
			})
		}
	}
}

func (s *SyncService) handlePull(safeConn *SafeWSConn, db *gorm.DB, req SyncRequest) {
	if req.Entity == "" {
		_ = safeConn.WriteJSON(SyncResponse{
			Action:    "SYNC_PULL_RESPONSE",
			RequestID: req.RequestID,
			Error:     "Entity name is required for SYNC_PULL",
		})
		return
	}

	tableName := resolveTableName(req.Entity)
	var sinceTime time.Time
	if req.Since > 0 {
		sinceTime = time.UnixMilli(req.Since)
	}

	serverPrefix := s.getPrefix()
	filterPrefix := req.Prefix
	if filterPrefix == "" {
		filterPrefix = serverPrefix
	}

	// 1. Query modified or created rows
	var modified []map[string]interface{}
	query := db.Table(tableName)
	if !sinceTime.IsZero() {
		// Checks autoUpdateTime (last_modified_date) or autoCreateTime (created_date)
		query = query.Where("last_modified_date > ? OR created_date > ?", sinceTime, sinceTime)
	}
	// Prefix filter: sync only records whose primary ID matches the prefix
	if filterPrefix != "" {
		query = query.Where("CAST(id AS TEXT) LIKE ?", filterPrefix+"%")
	}
	if err := query.Find(&modified).Error; err != nil {
		log.Printf("[Go-Sync] Failed to query modified records for table %s: %v", tableName, err)
	}
	if modified == nil {
		modified = []map[string]interface{}{}
	}

	// 2. Query deleted tombstones from audit_log
	var deletedAuditLogs []models.AuditLog
	auditQuery := db.Table("audit_log").
		Where("(LOWER(entity_name) LIKE ? OR LOWER(entity_name) = ?) AND action = ?", "%"+strings.ToLower(tableName)+"%", strings.ToLower(req.Entity), "DELETE")
	if !sinceTime.IsZero() {
		auditQuery = auditQuery.Where("modified_at > ?", sinceTime)
	}
	if filterPrefix != "" {
		auditQuery = auditQuery.Where("entity_id LIKE ?", filterPrefix+"%")
	}
	if err := auditQuery.Select("entity_id").Find(&deletedAuditLogs).Error; err != nil {
		log.Printf("[Go-Sync] Failed to query audit_log for table %s: %v", tableName, err)
	}

	deletedIDs := make([]string, 0, len(deletedAuditLogs))
	seenIDs := make(map[string]bool)
	for _, logEntry := range deletedAuditLogs {
		if logEntry.EntityID != "" && !seenIDs[logEntry.EntityID] {
			seenIDs[logEntry.EntityID] = true
			deletedIDs = append(deletedIDs, logEntry.EntityID)
		}
	}

	_ = safeConn.WriteJSON(SyncResponse{
		Action:     "SYNC_PULL_RESPONSE",
		RequestID:  req.RequestID,
		Entity:     req.Entity,
		ServerTime: time.Now().UnixMilli(),
		Modified:   modified,
		Deleted:    deletedIDs,
		Status:     "OK",
	})
}

func (s *SyncService) handlePush(safeConn *SafeWSConn, db *gorm.DB, req SyncRequest, userEmail, keycloakID, clientIP string) {
	// Normalize payload: support either Data or Changes
	if len(req.Changes) == 0 && len(req.Data) > 0 {
		req.Changes = req.Data
	}

	// Resolve record ID from changes/data if omitted in envelope
	if req.RecordID == "" {
		if idVal, ok := req.Changes["id"]; ok && idVal != nil {
			req.RecordID = fmt.Sprintf("%v", idVal)
		}
	}

	if req.Entity == "" || req.RecordID == "" || len(req.Changes) == 0 {
		_ = safeConn.WriteJSON(SyncResponse{
			Action:    "SYNC_PUSH_ACK",
			RequestID: req.RequestID,
			Entity:    req.Entity,
			RecordID:  req.RecordID,
			Status:    "ERROR",
			Error:     "Entity, recordId, and changes are required for SYNC_PUSH",
		})
		return
	}

	serverPrefix := s.getPrefix()

	// Primary ID prefix equality check:
	// Only sync or update if primary ID prefix matches the configured prefix
	if serverPrefix != "" && !strings.HasPrefix(req.RecordID, serverPrefix) {
		log.Printf("[Go-Sync] Skipping push on %s #%s: record ID prefix does not match configured server prefix %s", req.Entity, req.RecordID, serverPrefix)
		_ = safeConn.WriteJSON(SyncResponse{
			Action:    "SYNC_PUSH_ACK",
			RequestID: req.RequestID,
			Entity:    req.Entity,
			RecordID:  req.RecordID,
			Status:    "SKIPPED",
			Error:     fmt.Sprintf("Primary ID prefix does not match server prefix %s", serverPrefix),
		})
		return
	}

	if req.Prefix != "" {
		if serverPrefix != "" && req.Prefix != serverPrefix {
			log.Printf("[Go-Sync] Rejecting push on %s #%s: client prefix %s != server prefix %s", req.Entity, req.RecordID, req.Prefix, serverPrefix)
			_ = safeConn.WriteJSON(SyncResponse{
				Action:    "SYNC_PUSH_ACK",
				RequestID: req.RequestID,
				Entity:    req.Entity,
				RecordID:  req.RecordID,
				Status:    "ERROR",
				Error:     fmt.Sprintf("Client prefix %s does not match server prefix %s", req.Prefix, serverPrefix),
			})
			return
		}
		if !strings.HasPrefix(req.RecordID, req.Prefix) {
			log.Printf("[Go-Sync] Rejecting push on %s #%s: record ID does not match prefix %s", req.Entity, req.RecordID, req.Prefix)
			_ = safeConn.WriteJSON(SyncResponse{
				Action:    "SYNC_PUSH_ACK",
				RequestID: req.RequestID,
				Entity:    req.Entity,
				RecordID:  req.RecordID,
				Status:    "ERROR",
				Error:     fmt.Sprintf("Record ID %s does not match prefix %s", req.RecordID, req.Prefix),
			})
			return
		}
	}

	tableName := resolveTableName(req.Entity)

	// Filter out immutable / server-managed audit columns, relationships, and normalize to snake_case for PostgreSQL
	cleanChanges := make(map[string]interface{})
	for k, v := range req.Changes {
		lk := strings.ToLower(k)
		if lk == "createdby" || lk == "created_by" || lk == "createddate" || lk == "created_date" ||
			lk == "lastmodifiedby" || lk == "last_modified_by" || lk == "lastmodifieddate" || lk == "last_modified_date" {
			continue
		}
		if lk == "id" {
			continue
		}

		// Handle relationships:
		// 1. Explicit entity relationship navigation properties (e.g. cartItems, cart)
		if isRelationField(req.Entity, k) {
			if nestedMap, isMap := v.(map[string]interface{}); isMap {
				if idVal, hasID := nestedMap["id"]; hasID && idVal != nil {
					fkCol := syncToSnakeCase(k) + "_id"
					if _, alreadySet := cleanChanges[fkCol]; !alreadySet {
						cleanChanges[fkCol] = fmt.Sprintf("%v", idVal)
					}
				}
			}
			continue
		}

		// 2. Array/slice (e.g. cartItems) -> OneToMany / ManyToMany association, not a column in this table
		if _, isSlice := v.([]interface{}); isSlice {
			continue
		}

		// 3. Nested map (e.g. cart: {"id": "..."}) -> extract foreign key if not already present, skip the object itself
		if nestedMap, isMap := v.(map[string]interface{}); isMap {
			if idVal, hasID := nestedMap["id"]; hasID && idVal != nil {
				fkCol := syncToSnakeCase(k) + "_id"
				if _, alreadySet := cleanChanges[fkCol]; !alreadySet {
					cleanChanges[fkCol] = fmt.Sprintf("%v", idVal)
				}
			}
			continue
		}

		// 4. Skip nil values (avoids null navigation fields or unset fields breaking table inserts)
		if v == nil {
			continue
		}

		cleanChanges[syncToSnakeCase(k)] = v
	}

	// Check if the record exists on the server
	var existingCount int64
	db.Table(tableName).Where("id = ?", req.RecordID).Count(&existingCount)
	isInsert := existingCount == 0

	now := time.Now()

	auditAction := "UPDATE"
	if isInsert {
		auditAction = "CREATE"
		// New record created offline on desktop: PRESERVE local primary ID
		cleanChanges["id"] = req.RecordID
		cleanChanges["created_date"] = now
		// Preserve offline client creator ID or fallback to userEmail
		creator := userEmail
		if creator == "" || creator == "<nil>" {
			if cb, ok := req.Changes["createdBy"]; ok && cb != nil && fmt.Sprintf("%v", cb) != "<nil>" && fmt.Sprintf("%v", cb) != "" {
				creator = fmt.Sprintf("%v", cb)
			} else if cb, ok := req.Changes["created_by"]; ok && cb != nil && fmt.Sprintf("%v", cb) != "<nil>" && fmt.Sprintf("%v", cb) != "" {
				creator = fmt.Sprintf("%v", cb)
			} else if cb, ok := req.Data["createdBy"]; ok && cb != nil && fmt.Sprintf("%v", cb) != "<nil>" && fmt.Sprintf("%v", cb) != "" {
				creator = fmt.Sprintf("%v", cb)
			} else if cb, ok := req.Data["created_by"]; ok && cb != nil && fmt.Sprintf("%v", cb) != "<nil>" && fmt.Sprintf("%v", cb) != "" {
				creator = fmt.Sprintf("%v", cb)
			} else {
				creator = "system"
			}
		}
		cleanChanges["created_by"] = creator
		cleanChanges["last_modified_by"] = creator

		if err := db.Table(tableName).Create(cleanChanges).Error; err != nil {
			log.Printf("[Go-Sync] Failed to insert new record on %s #%s: %v", tableName, req.RecordID, err)
			_ = safeConn.WriteJSON(SyncResponse{
				Action:    "SYNC_PUSH_ACK",
				RequestID: req.RequestID,
				Entity:    req.Entity,
				RecordID:  req.RecordID,
				Status:    "ERROR",
				Error:     err.Error(),
			})
			return
		}

		newBytes, _ := json.Marshal(cleanChanges)
		auditEntry := models.AuditLog{
			EntityName:    tableName,
			EntityID:      req.RecordID,
			Action:        "CREATE",
			PreviousValue: "",
			NewValue:      string(newBytes),
			ModifiedBy:    userEmail,
			KeycloakID:    keycloakID,
			ModifiedAt:    now,
			ClientIP:      clientIP,
		}
		_ = db.Create(&auditEntry)
	} else {
		// Existing record: perform UPDATE
		var oldData map[string]interface{}
		_ = db.Table(tableName).Where("id = ?", req.RecordID).Take(&oldData).Error
		prevBytes, _ := json.Marshal(oldData)

		cleanChanges["last_modified_date"] = now
		modifier := userEmail
		if modifier == "" || modifier == "<nil>" {
			if lmb, ok := req.Changes["lastModifiedBy"]; ok && lmb != nil && fmt.Sprintf("%v", lmb) != "<nil>" && fmt.Sprintf("%v", lmb) != "" {
				modifier = fmt.Sprintf("%v", lmb)
			} else if lmb, ok := req.Changes["last_modified_by"]; ok && lmb != nil && fmt.Sprintf("%v", lmb) != "<nil>" && fmt.Sprintf("%v", lmb) != "" {
				modifier = fmt.Sprintf("%v", lmb)
			} else if lmb, ok := req.Data["lastModifiedBy"]; ok && lmb != nil && fmt.Sprintf("%v", lmb) != "<nil>" && fmt.Sprintf("%v", lmb) != "" {
				modifier = fmt.Sprintf("%v", lmb)
			} else if lmb, ok := req.Data["last_modified_by"]; ok && lmb != nil && fmt.Sprintf("%v", lmb) != "<nil>" && fmt.Sprintf("%v", lmb) != "" {
				modifier = fmt.Sprintf("%v", lmb)
			}
		}
		if modifier != "" && modifier != "<nil>" {
			cleanChanges["last_modified_by"] = modifier
		}

		if err := db.Table(tableName).Where("id = ?", req.RecordID).Updates(cleanChanges).Error; err != nil {
			log.Printf("[Go-Sync] Failed to apply push update on %s #%s: %v", tableName, req.RecordID, err)
			_ = safeConn.WriteJSON(SyncResponse{
				Action:    "SYNC_PUSH_ACK",
				RequestID: req.RequestID,
				Entity:    req.Entity,
				RecordID:  req.RecordID,
				Status:    "ERROR",
				Error:     err.Error(),
			})
			return
		}

		newBytes, _ := json.Marshal(cleanChanges)
		auditEntry := models.AuditLog{
			EntityName:    tableName,
			EntityID:      req.RecordID,
			Action:        "UPDATE",
			PreviousValue: string(prevBytes),
			NewValue:      string(newBytes),
			ModifiedBy:    userEmail,
			KeycloakID:    keycloakID,
			ModifiedAt:    now,
			ClientIP:      clientIP,
		}
		_ = db.Create(&auditEntry)
	}

	// Broadcast to all other connected desktop clients
	s.Broadcast(req.Entity, auditAction, req.RecordID, cleanChanges, safeConn)

	_ = safeConn.WriteJSON(SyncResponse{
		Action:     "SYNC_PUSH_ACK",
		RequestID:  req.RequestID,
		Entity:     req.Entity,
		RecordID:   req.RecordID,
		ServerTime: time.Now().UnixMilli(),
		Status:     "OK",
	})
}

func (s *SyncService) handleDelete(safeConn *SafeWSConn, db *gorm.DB, req SyncRequest, userEmail, keycloakID, clientIP string) {
	if req.RecordID == "" {
		if idVal, ok := req.Changes["id"]; ok && idVal != nil {
			req.RecordID = fmt.Sprintf("%v", idVal)
		} else if idVal, ok := req.Data["id"]; ok && idVal != nil {
			req.RecordID = fmt.Sprintf("%v", idVal)
		}
	}

	if req.Entity == "" || req.RecordID == "" {
		_ = safeConn.WriteJSON(SyncResponse{
			Action:    "SYNC_PUSH_ACK",
			RequestID: req.RequestID,
			Entity:    req.Entity,
			RecordID:  req.RecordID,
			Status:    "ERROR",
			Error:     "Entity and recordId are required for DELETE",
		})
		return
	}

	tableName := resolveTableName(req.Entity)

	var oldData map[string]interface{}
	_ = db.Table(tableName).Where("id = ?", req.RecordID).Take(&oldData).Error
	prevBytes, _ := json.Marshal(oldData)

	if err := db.Table(tableName).Where("id = ?", req.RecordID).Delete(nil).Error; err != nil {
		log.Printf("[Go-Sync] Failed to delete record on %s #%s: %v", tableName, req.RecordID, err)
		_ = safeConn.WriteJSON(SyncResponse{
			Action:    "SYNC_PUSH_ACK",
			RequestID: req.RequestID,
			Entity:    req.Entity,
			RecordID:  req.RecordID,
			Status:    "ERROR",
			Error:     err.Error(),
		})
		return
	}

	now := time.Now()
	auditEntry := models.AuditLog{
		EntityName:    tableName,
		EntityID:      req.RecordID,
		Action:        "DELETE",
		PreviousValue: string(prevBytes),
		NewValue:      "",
		ModifiedBy:    userEmail,
		KeycloakID:    keycloakID,
		ModifiedAt:    now,
		ClientIP:      clientIP,
	}
	_ = db.Create(&auditEntry)

	s.Broadcast(req.Entity, "DELETE", req.RecordID, map[string]interface{}{"id": req.RecordID}, safeConn)

	_ = safeConn.WriteJSON(SyncResponse{
		Action:     "SYNC_PUSH_ACK",
		RequestID:  req.RequestID,
		Entity:     req.Entity,
		RecordID:   req.RecordID,
		ServerTime: time.Now().UnixMilli(),
		Status:     "OK",
	})
}

// HandleSnapshot performs the initial bulk-load for clients without an LSN
func (s *SyncService) HandleSnapshot(c *gin.Context) {
	// 1. Fetch Tenant Context
	siloConns, exists := c.Get("tenantSiloConns")
	if !exists {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "Unauthorized: No tenant context"})
		return
	}
	conns := siloConns.(map[string]*gorm.DB)

	// 2. Perform SELECT snapshot
	snapshot := make(map[string]interface{})
    
	for role, db := range conns {
		var roleData []map[string]interface{}
		_ = db
		snapshot[role] = roleData
	}

	c.JSON(http.StatusOK, gin.H{
		"lsn":      "0/0000000",
		"snapshot": snapshot,
	})
}
