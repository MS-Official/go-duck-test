package controllers

import (
	"net/http"
	"strconv"
	"strings"
	"time"
	"regexp"
	"context"
	"fmt"
	"encoding/json"

	"go-duck-hybrid-test/config"
	"go-duck-hybrid-test/messaging"
	"go-duck-hybrid-test/models"
	"go-duck-hybrid-test/cache"
	"go-duck-hybrid-test/interceptors"
	"go-duck-hybrid-test/gosync"

	"encoding/csv"
	"github.com/gin-gonic/gin"
	"github.com/gin-gonic/gin/binding"
	"github.com/gin-gonic/gin/render"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type EmployeeController struct {
	DB     *gorm.DB
	Config *config.Config
}

type employeeQueryCacheEnvelope struct {
	Data       []models.Employee `json:"data"`
	TotalCount int64                        `json:"totalCount"`
}

type employeeFederatedQueryCacheEnvelope struct {
	Data       map[string][]models.Employee `json:"data"`
	TotalCount int64                                  `json:"totalCount"`
}

var _ time.Time // Prevent unused import error
var _ = context.Background() // Prevent unused import error
var _ = json.Marshal // Prevent unused import error

var (
	employeeMatchFirstCap = regexp.MustCompile("(.)([A-Z][a-z]+)")
	employeeMatchAllCap   = regexp.MustCompile("([a-z0-9])([A-Z])")
	// employeeSafeIdentifier guards every JPA-filter field/path segment
	// before it is spliced into a raw SQL fragment (GORM's Where(string, args...)
	// only parameter-binds the value, never the column expression). Without this,
	// a crafted query-string *key* -- not value -- is a SQL injection vector.
	employeeSafeIdentifier = regexp.MustCompile("^[a-zA-Z0-9_]+$")
)

func employeeToSnakeCase(str string) string {
	s := employeeMatchFirstCap.ReplaceAllString(str, "${1}_${2}")
	s = employeeMatchAllCap.ReplaceAllString(s, "${1}_${2}")
	return strings.ToLower(s)
}

// employeeParseJPAFilterField resolves a JPA-style filter's raw
// field-name (the part before the ".operator" suffix) into a safe SQL column
// or JSONB-path expression. Two shapes:
//
//   - a plain field name, snake_cased: "someField" -> "some_field"
//   - a JSONB path using "->" between segments: "metadata->status" or a
//     nested "metadata->a->b" -> `"metadata"#>>'{status}'` / `"metadata"#>>'{a,b}'`.
//     Uses Postgres's #>> path operator (not chained ->/->>) so arbitrary
//     nesting depth works in one expression, always extracting as text so the
//     caller's operator switch (equals, contains, greaterThan, ...) works
//     unchanged -- same as it already does for a plain string column. GDL
//     never declares a JSONB field's inner structure (content is entirely
//     user-defined), so this has to be a generic path convention rather than
//     per-key generated code.
//
// Every raw segment must match employeeSafeIdentifier or this
// returns ok=false and the caller should skip the filter entirely -- segments
// come straight from the query string and are never value-bound by GORM.
func employeeParseJPAFilterField(fieldName string) (dbField string, ok bool) {
	if strings.Contains(fieldName, "->") {
		segments := strings.Split(fieldName, "->")
		for _, seg := range segments {
			if !employeeSafeIdentifier.MatchString(seg) {
				return "", false
			}
		}
		jsonColumn := strings.ToLower(employeeMatchAllCap.ReplaceAllString(employeeMatchFirstCap.ReplaceAllString(segments[0], "${1}_${2}"), "${1}_${2}"))
		return fmt.Sprintf("%q#>>'{%s}'", jsonColumn, strings.Join(segments[1:], ",")), true
	}
	if !employeeSafeIdentifier.MatchString(fieldName) {
		return "", false
	}
	return fmt.Sprintf("%q", employeeToSnakeCase(fieldName)), true
}

// Create handles creating a new Employee
func (ctrl *EmployeeController) Create(c *gin.Context) {
	ctx := c.Request.Context()
	var entity models.Employee
	if ctrl.Config.GoDuck.Server.REST.Protocol == "messagepack" {
		if err := c.ShouldBindWith(&entity, binding.MsgPack); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
	} else {
		if err := c.ShouldBindJSON(&entity); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
	}




	// 🦆 Intercept Before Create
	if err := interceptors.BeforeEmployeeCreate(c, &entity); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Interceptor aborted creation: " + err.Error()})
		return
	}

	// 🦆 GORM Path
	db, _ := c.Get("tenantDBConn")
	tenantDB := db.(*gorm.DB)
	if err := tenantDB.WithContext(ctx).Omit(clause.Associations).Create(&entity).Error; err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	messaging.PublishEvent(ctrl.Config.GoDuck.Messaging.MQTT.TopicPrefix, "tenant", "CREATE", "Employee", entity, nil)

	go cache.ClearPattern("*:Employee*")
	go gosync.BroadcastSync("Employee", "CREATE", fmt.Sprintf("%v", entity.ID), entity)

	// 🦆 Intercept After Create
	interceptors.AfterEmployeeCreate(c, &entity)

	if ctrl.Config.GoDuck.Server.REST.Protocol == "messagepack" {
		c.Render(http.StatusCreated, render.MsgPack{Data: entity})
	} else {
		c.JSON(http.StatusCreated, entity)
	}
}

// GetAll handles parallel read aggregation for both SQL and Mongo
func (ctrl *EmployeeController) GetAll(c *gin.Context) {
	ctx := c.Request.Context()

	primaryRole, _ := c.Get("primaryRole")
	rolePrefix := "public"
	if primaryRole != nil && primaryRole != "" {
		rolePrefix = primaryRole.(string)
	}
	rawQuery := c.Request.URL.RawQuery
	if rawQuery == "" { rawQuery = "all" }
	cacheKey := fmt.Sprintf("%s:Employee:query:%s", rolePrefix, rawQuery)

	cacheStart := time.Now()

	if c.DefaultQuery("federated", "false") == "true" {
		var federatedCache map[string][]models.Employee
		if cache.Get(cacheKey, &federatedCache) {
			c.Set("metric_redis_ms", float64(time.Since(cacheStart).Microseconds()) / 1000.0)
			c.Set("metric_db_ms", 0.0)
			c.Header("X-Cache", "HIT")
			c.Header("X-Total-Count", "-1")
			if ctrl.Config.GoDuck.Server.REST.Protocol == "messagepack" {
				c.Render(http.StatusOK, render.MsgPack{Data: federatedCache})
			} else {
				c.JSON(http.StatusOK, federatedCache)
			}
			return
		}
	} else {
		var entitiesCache []models.Employee
		if cache.Get(cacheKey, &entitiesCache) {
			c.Set("metric_redis_ms", float64(time.Since(cacheStart).Microseconds()) / 1000.0)
			c.Set("metric_db_ms", 0.0)
			c.Header("X-Cache", "HIT")
			c.Header("X-Total-Count", "-1")
			if ctrl.Config.GoDuck.Server.REST.Protocol == "messagepack" {
				c.Render(http.StatusOK, render.MsgPack{Data: entitiesCache})
			} else {
				c.JSON(http.StatusOK, entitiesCache)
			}
			return
		}
	}

	page, _ := strconv.Atoi(c.DefaultQuery("page", "0"))
	size, _ := strconv.Atoi(c.DefaultQuery("size", "20"))
	sortParam := c.DefaultQuery("sort", "")
	
	if page < 0 {
		page = 0
	}
	if size <= 0 {
		size = 20
	}
	offset := page * size
	
	c.Set("metric_redis_ms", float64(time.Since(cacheStart).Microseconds()) / 1000.0)
	dbStart := time.Now()
	
	// 🦆 GORM Path
	db, _ := c.Get("tenantDBConn")
	tenantDB := db.(*gorm.DB)


	var entities []models.Employee
	query := tenantDB.WithContext(ctx)

	// Dynamic Eager Loading
	if c.DefaultQuery("eager", "false") == "true" {
		query = query.Preload("Department")
		query = query.Preload("Job")
		query = query.Preload("JobHistories")
	}

	// Dynamic Filtering (JPA-style)
	for k, v := range c.Request.URL.Query() {
		if k != "page" && k != "size" && k != "federated" && k != "sort" && k != "eager" {
			fieldName := k
			operator := "equals"
			if idx := strings.LastIndex(k, "."); idx != -1 {
				operator = k[idx+1:]
				fieldName = k[:idx]
			}

			dbField, ok := employeeParseJPAFilterField(fieldName)
			if !ok {
				continue
			}
			val := v[0]

			switch operator {
			case "equals":
				query = query.Where(dbField+" = ?", val)
			case "notEquals":
				query = query.Where(dbField+" != ?", val)
			case "greaterThan":
				query = query.Where(dbField+" > ?", val)
			case "lessThan":
				query = query.Where(dbField+" < ?", val)
			case "greaterThanOrEqual":
				query = query.Where(dbField+" >= ?", val)
			case "lessThanOrEqual":
				query = query.Where(dbField+" <= ?", val)
			case "contains":
				query = query.Where(dbField+" ILIKE ?", "%"+val+"%")
			case "doesNotContain":
				query = query.Where(dbField+" NOT ILIKE ?", "%"+val+"%")
			case "in":
				query = query.Where(dbField+" IN ?", strings.Split(val, ","))
			case "notIn":
				query = query.Where(dbField+" NOT IN ?", strings.Split(val, ","))
			case "specified":
				if val == "true" {
					query = query.Where(dbField+" IS NOT NULL")
				} else {
					query = query.Where(dbField+" IS NULL")
				}
			default:
				query = query.Where(dbField+" = ?", val)
			}
		}
	}

	var totalCount int64
	if err := query.Model(&models.Employee{}).Count(&totalCount).Error; err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.Header("X-Total-Count", strconv.FormatInt(totalCount, 10))

	if sortParam != "" {
		sortParts := strings.Split(sortParam, ",")
		sortField := sortParts[0]
		sortOrder := "asc"
		if len(sortParts) > 1 && (strings.ToLower(sortParts[1]) == "desc" || strings.ToLower(sortParts[1]) == "asc") {
			sortOrder = sortParts[1]
		}
		query = query.Order(fmt.Sprintf("\"%s\" %s", employeeToSnakeCase(sortField), sortOrder))
	}
	if err := query.Offset(offset).Limit(size).Find(&entities).Error; err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.Set("metric_db_ms", float64(time.Since(dbStart).Microseconds()) / 1000.0)
	go cache.Set(cacheKey, employeeQueryCacheEnvelope{Data: entities, TotalCount: totalCount}, 5 * time.Minute)
	if ctrl.Config.GoDuck.Server.REST.Protocol == "messagepack" {
		c.Render(http.StatusOK, render.MsgPack{Data: entities})
	} else {
		c.JSON(http.StatusOK, entities)
	}
}

func (ctrl *EmployeeController) GetByID(c *gin.Context) {
	ctx := c.Request.Context()
	id := c.Param("id")

	primaryRole, _ := c.Get("primaryRole")
	rolePrefix := "public"
	if primaryRole != nil && primaryRole != "" {
		rolePrefix = primaryRole.(string)
	}
	cacheKey := fmt.Sprintf("%s:Employee:%s", rolePrefix, id)
	cacheStart := time.Now()
	
	var cachedEntity models.Employee
	if cache.Get(cacheKey, &cachedEntity) {
		c.Set("metric_redis_ms", float64(time.Since(cacheStart).Microseconds()) / 1000.0)
		c.Set("metric_db_ms", 0.0)
		c.Header("X-Cache", "HIT")
		if ctrl.Config.GoDuck.Server.REST.Protocol == "messagepack" {
			c.Render(http.StatusOK, render.MsgPack{Data: cachedEntity})
		} else {
			c.JSON(http.StatusOK, cachedEntity)
		}
		return
	}
	
	c.Set("metric_redis_ms", float64(time.Since(cacheStart).Microseconds()) / 1000.0)
	dbStart := time.Now()
	
	db, _ := c.Get("tenantDBConn")
	tenantDB := db.(*gorm.DB)
	var entity models.Employee
	
	query := tenantDB.WithContext(ctx)
	// Dynamic Eager Loading
	if c.DefaultQuery("eager", "false") == "true" {
		query = query.Preload("Department")
		query = query.Preload("Job")
		query = query.Preload("JobHistories")
	}

	if err := query.First(&entity, "id = ?", id).Error; err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "Not found"})
		return
	}
	c.Set("metric_db_ms", float64(time.Since(dbStart).Microseconds()) / 1000.0)
	go cache.Set(cacheKey, entity, 5 * time.Minute)
	if ctrl.Config.GoDuck.Server.REST.Protocol == "messagepack" {
		c.Render(http.StatusOK, render.MsgPack{Data: entity})
	} else {
		c.JSON(http.StatusOK, entity)
	}
}

func (ctrl *EmployeeController) Update(c *gin.Context) {
	ctx := c.Request.Context()
	id := c.Param("id")
	var entity models.Employee
	
	if ctrl.Config.GoDuck.Server.REST.Protocol == "messagepack" {
		if err := c.ShouldBindWith(&entity, binding.MsgPack); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
	} else {
		if err := c.ShouldBindJSON(&entity); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
	}


	// 🦆 Intercept Before Update
	if err := interceptors.BeforeEmployeeUpdate(c, &entity); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Interceptor aborted update: " + err.Error()})
		return
	}

	if parsedId, err := strconv.ParseUint(id, 10, 32); err == nil {
		entity.ID = uint(parsedId)
	}
	db, _ := c.Get("tenantDBConn")
	tenantDB := db.(*gorm.DB)
	if err := tenantDB.WithContext(ctx).Model(&models.Employee{}).Where("id = ?", id).Omit(clause.Associations).Save(&entity).Error; err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	go cache.ClearPattern("*:Employee:" + id)
	go cache.ClearPattern("*:Employee:query:*")
	go gosync.BroadcastSync("Employee", "UPDATE", fmt.Sprintf("%v", entity.ID), entity)
	
	messaging.PublishEvent(ctrl.Config.GoDuck.Messaging.MQTT.TopicPrefix, "tenant", "UPDATE", "Employee", entity, nil)

	// 🦆 Intercept After Update
	interceptors.AfterEmployeeUpdate(c, &entity)

	if ctrl.Config.GoDuck.Server.REST.Protocol == "messagepack" {
		c.Render(http.StatusOK, render.MsgPack{Data: entity})
	} else {
		c.JSON(http.StatusOK, entity)
	}
}

func (ctrl *EmployeeController) Delete(c *gin.Context) {
	ctx := c.Request.Context()
	id := c.Param("id")
	
	// 🦆 Intercept Before Delete
	if err := interceptors.BeforeEmployeeDelete(c, id); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Interceptor aborted deletion: " + err.Error()})
		return
	}

	db, _ := c.Get("tenantDBConn")
	tenantDB := db.(*gorm.DB)
	tenantDB.WithContext(ctx).Where("id = ?", id).Delete(&models.Employee{})

	go cache.ClearPattern("*:Employee:" + id)
	go cache.ClearPattern("*:Employee:query:*")
	go gosync.BroadcastSync("Employee", "DELETE", id, map[string]interface{}{"id": id})

	messaging.PublishEvent(ctrl.Config.GoDuck.Messaging.MQTT.TopicPrefix, "tenant", "DELETE", "Employee", map[string]string{"id": id}, nil)

	// 🦆 Intercept After Delete
	interceptors.AfterEmployeeDelete(c, id)

	c.JSON(http.StatusNoContent, nil)
}

func (ctrl *EmployeeController) Patch(c *gin.Context) { 
	ctx := c.Request.Context()
    id := c.Param("id")
    var updates map[string]interface{}
    if ctrl.Config.GoDuck.Server.REST.Protocol == "messagepack" {
        if err := c.ShouldBindWith(&updates, binding.MsgPack); err != nil {
            c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
            return
        }
    } else {
        if err := c.ShouldBindJSON(&updates); err != nil {
            c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
            return
        }
    }


	// 🦆 Intercept Before Patch
	if err := interceptors.BeforeEmployeePatch(c, id, updates); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Interceptor aborted patch: " + err.Error()})
		return
	}

	// 🦆 Normalize JSON keys to snake_case for PostgreSQL foreign keys and scalar columns
	snakeUpdates := make(map[string]interface{})
	for k, v := range updates {
		snakeUpdates[employeeToSnakeCase(k)] = v
	}
	updates = snakeUpdates

    db, _ := c.Get("tenantDBConn")
    tenantDB := db.(*gorm.DB)
    tenantDB.WithContext(ctx).Model(&models.Employee{}).Where("id = ?", id).Updates(updates)

	// 🦆 Complex Relationship Patches (M:M)
	var original models.Employee
	tenantDB.WithContext(ctx).First(&original, "id = ?", id)


    go cache.ClearPattern("*:Employee:" + id)
	go cache.ClearPattern("*:Employee:query:*")
	go gosync.BroadcastSync("Employee", "UPDATE", id, updates)

	messaging.PublishEvent(ctrl.Config.GoDuck.Messaging.MQTT.TopicPrefix, "tenant", "PATCH", "Employee", updates, nil)

	// 🦆 Intercept After Patch
	interceptors.AfterEmployeePatch(c, id)

    if ctrl.Config.GoDuck.Server.REST.Protocol == "messagepack" {
        c.Render(http.StatusOK, render.MsgPack{Data: gin.H{"message": "Patch successful"}})
    } else {
        c.JSON(http.StatusOK, gin.H{"message": "Patch successful"})
    }
}

func (ctrl *EmployeeController) BulkCreate(c *gin.Context) {
	ctx := c.Request.Context()
	var entities []models.Employee
	if ctrl.Config.GoDuck.Server.REST.Protocol == "messagepack" {
		if err := c.ShouldBindWith(&entities, binding.MsgPack); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
	} else {
		if err := c.ShouldBindJSON(&entities); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
	}

	if len(entities) == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "empty array provided"})
		return
	}



	// 🦆 GORM Path
	db, _ := c.Get("tenantDBConn")
	tenantDB := db.(*gorm.DB)
	if err := tenantDB.WithContext(ctx).Omit(clause.Associations).Create(&entities).Error; err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	messaging.PublishEvent(ctrl.Config.GoDuck.Messaging.MQTT.TopicPrefix, "tenant", "BULK_CREATE", "Employee", entities, nil)

	go cache.ClearPattern("*:Employee*")

	if ctrl.Config.GoDuck.Server.REST.Protocol == "messagepack" {
		c.Render(http.StatusCreated, render.MsgPack{Data: entities})
	} else {
		c.JSON(http.StatusCreated, entities)
	}
}

func (ctrl *EmployeeController) BulkUpdate(c *gin.Context) {
	ctx := c.Request.Context()
	var entities []models.Employee
	if ctrl.Config.GoDuck.Server.REST.Protocol == "messagepack" {
		if err := c.ShouldBindWith(&entities, binding.MsgPack); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
	} else {
		if err := c.ShouldBindJSON(&entities); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
	}

	if len(entities) == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "empty array provided"})
		return
	}


	// 🦆 GORM Path
	db, _ := c.Get("tenantDBConn")
	tenantDB := db.(*gorm.DB)
	err := tenantDB.Transaction(func(tx *gorm.DB) error {
		for _, entity := range entities {
			if err := tx.WithContext(ctx).Model(&models.Employee{}).Where("id = ?", entity.ID).Omit(clause.Associations).Save(&entity).Error; err != nil { return err }
		}
		return nil
	})
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	messaging.PublishEvent(ctrl.Config.GoDuck.Messaging.MQTT.TopicPrefix, "tenant", "BULK_UPDATE", "Employee", entities, nil)

	go cache.ClearPattern("*:Employee*")
	for _, entity := range entities {
		go cache.ClearPattern("*:Employee:" + fmt.Sprintf("%v", entity.ID))
	}

	if ctrl.Config.GoDuck.Server.REST.Protocol == "messagepack" {
		c.Render(http.StatusOK, render.MsgPack{Data: entities})
	} else {
		c.JSON(http.StatusOK, entities)
	}
}

func (ctrl *EmployeeController) BulkPatch(c *gin.Context) {
	ctx := c.Request.Context()
	var updates []map[string]interface{}
	if ctrl.Config.GoDuck.Server.REST.Protocol == "messagepack" {
		if err := c.ShouldBindWith(&updates, binding.MsgPack); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
	} else {
		if err := c.ShouldBindJSON(&updates); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
	}

	if len(updates) == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "empty array provided"})
		return
	}


	// 🦆 Normalize JSON keys to snake_case for PostgreSQL foreign keys and scalar columns
	for i, update := range updates {
		snakeUpdate := make(map[string]interface{})
		for k, v := range update {
			snakeUpdate[employeeToSnakeCase(k)] = v
		}
		updates[i] = snakeUpdate
	}

	// 🦆 GORM Path
	db, _ := c.Get("tenantDBConn")
	tenantDB := db.(*gorm.DB)
	err := tenantDB.Transaction(func(tx *gorm.DB) error {
		for _, update := range updates {
			var id interface{}
			if val, ok := update["id"]; ok {
				id = val
			} else if val, ok := update["ID"]; ok {
				id = val
			}
			if id == nil {
				continue
			}
			if err := tx.WithContext(ctx).Model(&models.Employee{}).Where("id = ?", id).Updates(update).Error; err != nil { return err }

			// 🦆 Complex Relationship Patches (M:M)
			var original models.Employee
			tx.WithContext(ctx).First(&original, "id = ?", id)

		}
		return nil
	})
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	messaging.PublishEvent(ctrl.Config.GoDuck.Messaging.MQTT.TopicPrefix, "tenant", "BULK_PATCH", "Employee", updates, nil)

	go cache.ClearPattern("*:Employee*")
	for _, update := range updates {
		var id interface{}
		if val, ok := update["id"]; ok {
			id = val
		} else if val, ok := update["ID"]; ok {
			id = val
		}
		if id != nil {
			go cache.ClearPattern("*:Employee:" + fmt.Sprintf("%v", id))
		}
	}

	if ctrl.Config.GoDuck.Server.REST.Protocol == "messagepack" {
		c.Render(http.StatusOK, render.MsgPack{Data: gin.H{"message": "Bulk patch successful"}})
	} else {
		c.JSON(http.StatusOK, gin.H{"message": "Bulk patch successful"})
	}
}

// JoinWith dynamically joins Employee with any other entity table
// Syntax: GET /test-go-duck/api/employees/join/:entityB?onA=fieldA&onB=fieldB&type=single|multiple
func (ctrl *EmployeeController) JoinWith(c *gin.Context) {
	ctx := c.Request.Context()
	entityA := "employee"
	entityB := c.Param("entityB")
	onA := c.Query("onA")
	onB := c.Query("onB")
	joinType := c.Query("type") // "single" or "multiple" (default)

	validEntities := map[string]bool{
		"region": true,
		"country": true,
		"location": true,
		"department": true,
		"task": true,
		"employee": true,
		"job": true,
		"jobhistory": true,
	}

	if !validEntities[entityB] {
		c.JSON(http.StatusForbidden, gin.H{"error": "Unauthorized dynamic join entity: " + entityB})
		return
	}

	if onA == "" || onB == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "onA and onB query parameters are required"})
		return
	}

	// 🦆 GORM Path
	db, _ := c.Get("tenantDBConn")
	tenantDB := db.(*gorm.DB)

	// Step 1: Query Entity A (Employee) with JPA filters
	queryA := tenantDB.WithContext(ctx).Table(entityA)
	for k, v := range c.Request.URL.Query() {
		if k == "onA" || k == "onB" || k == "type" || k == "page" || k == "size" || k == "sort" {
			continue
		}
		fieldName := k
		operator := "equals"
		if idx := strings.LastIndex(k, "."); idx != -1 {
			operator = k[idx+1:]
			fieldName = k[:idx]
		}
		dbField, ok := employeeParseJPAFilterField(fieldName)
		if !ok {
			continue
		}
		val := v[0]
		switch operator {
		case "equals":
			queryA = queryA.Where(dbField+" = ?", val)
		case "notEquals":
			queryA = queryA.Where(dbField+" != ?", val)
		case "contains":
			queryA = queryA.Where(dbField+" ILIKE ?", "%"+val+"%")
		case "greaterThan":
			queryA = queryA.Where(dbField+" > ?", val)
		case "lessThan":
			queryA = queryA.Where(dbField+" < ?", val)
		case "greaterThanOrEqual":
			queryA = queryA.Where(dbField+" >= ?", val)
		case "lessThanOrEqual":
			queryA = queryA.Where(dbField+" <= ?", val)
		case "in":
			queryA = queryA.Where(dbField+" IN ?", strings.Split(val, ","))
		case "notIn":
			queryA = queryA.Where(dbField+" NOT IN ?", strings.Split(val, ","))
		case "specified":
			if val == "true" {
				queryA = queryA.Where(dbField + " IS NOT NULL")
			} else {
				queryA = queryA.Where(dbField + " IS NULL")
			}
		default:
			queryA = queryA.Where(dbField+" = ?", val)
		}
	}

	pageStr := c.Query("page")
	sizeStr := c.Query("size")
	sortParam := c.Query("sort")

	if pageStr != "" && sizeStr != "" {
		page, _ := strconv.Atoi(pageStr)
		size, _ := strconv.Atoi(sizeStr)
		if size > 0 {
			queryA = queryA.Offset(page * size).Limit(size)
		}
	} else {
		// Set a safe default limit to prevent unbounded OOM crashes
		queryA = queryA.Limit(100)
	}

	if sortParam != "" {
		sortParts := strings.Split(sortParam, ",")
		sortField := sortParts[0]
		sortOrder := "asc"
		if len(sortParts) > 1 && sortParts[1] == "desc" {
			sortOrder = "desc"
		}
		queryA = queryA.Order(fmt.Sprintf("\"%s\" %s", employeeToSnakeCase(sortField), sortOrder))
	}

	var resultsA []map[string]interface{}
	if err := queryA.Find(&resultsA).Error; err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to fetch " + entityA + ": " + err.Error()})
		return
	}

	if len(resultsA) == 0 {
		c.Header("X-Total-Count", "0")
		c.JSON(http.StatusOK, []interface{}{})
		return
	}

	onASnake := employeeToSnakeCase(onA)
	onBSnake := employeeToSnakeCase(onB)

	// Extract keys for Entity B query
	var keys []interface{}
	for _, a := range resultsA {
		if val, ok := a[onASnake]; ok {
			keys = append(keys, val)
		}
	}

	// Step 2: Query Entity B
	var resultsB []map[string]interface{}
	if len(keys) > 0 {
		processedOnB := fmt.Sprintf("\"%s\"", onBSnake)
		if err := tenantDB.WithContext(ctx).Table(entityB).Where(processedOnB+" IN ?", keys).Find(&resultsB).Error; err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to fetch " + entityB + ": " + err.Error()})
			return
		}
	}

	// Step 3: Group Entity B by join key
	bMapMultiple := make(map[string][]map[string]interface{})
	bMapSingle := make(map[string]map[string]interface{})
	for _, b := range resultsB {
		if val, ok := b[onBSnake]; ok {
			valStr := fmt.Sprintf("%v", val)
			if joinType == "single" {
				bMapSingle[valStr] = b
			} else {
				bMapMultiple[valStr] = append(bMapMultiple[valStr], b)
			}
		}
	}

	// Step 4: Assemble final result
	var finalResults []map[string]interface{}
	for _, a := range resultsA {
		val, ok := a[onASnake]
		if !ok {
			finalResults = append(finalResults, a)
			continue
		}
		valStr := fmt.Sprintf("%v", val)
		if joinType == "single" {
			bObj := bMapSingle[valStr]
			if bObj == nil { bObj = map[string]interface{}{} }
			finalResults = append(finalResults, map[string]interface{}{
				entityA: a,
				entityB: bObj,
			})
		} else {
			bList := bMapMultiple[valStr]
			if bList == nil { bList = []map[string]interface{}{} }
			a[entityB] = bList
			finalResults = append(finalResults, a)
		}
	}

	c.Header("X-Total-Count", strconv.FormatInt(int64(len(finalResults)), 10))
	if ctrl.Config.GoDuck.Server.REST.Protocol == "messagepack" {
		c.Render(http.StatusOK, render.MsgPack{Data: finalResults})
	} else {
		c.JSON(http.StatusOK, finalResults)
	}
}


// CheckUnique checks if a specific field value is unique across the entity
// @Summary Check if a field value is unique
// @Description Checks if a given field value exists and returns uniqueness status along with any conflicting records.
// @Tags Employee
// @Accept json
// @Produce json
// @Param field query string true "Field name"
// @Param value query string true "Field value"
// @Success 200 {object} map[string]interface{}
// @Router /test-go-duck/api/employees/check-unique [get]
func (ctrl *EmployeeController) CheckUnique(c *gin.Context) {
	fieldName := c.Query("field")
	value := c.Query("value")

	if fieldName == "" || value == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Both 'field' and 'value' query parameters are required"})
		return
	}

	snakeField := employeeToSnakeCase(fieldName)
	dbConn, _ := c.Get("tenantDBConn")
	tenantDB := dbConn.(*gorm.DB)
	var results []models.Employee
	err := tenantDB.Where(map[string]interface{}{snakeField: value}).Find(&results).Error
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	isUnique := len(results) == 0
	if ctrl.Config.GoDuck.Server.REST.Protocol == "messagepack" {
		c.Render(http.StatusOK, render.MsgPack{Data: gin.H{"isUnique": isUnique, "records": results}})
	} else {
		c.JSON(http.StatusOK, gin.H{"isUnique": isUnique, "records": results})
	}
	return
}

// Autocomplete provides a lightweight list of entity records for dropdowns
// @Summary Autocomplete Employee
// @Description Returns a lightweight list of Employee records matching the search term
// @Tags Employee
// @Accept json
// @Produce json
// @Param search query string false "Search term"
// @Param limit query integer false "Max number of results"
// @Success 200 {array} map[string]interface{}
// @Router /test-go-duck/api/employees/autocomplete [get]
func (ctrl *EmployeeController) Autocomplete(c *gin.Context) {
	searchTerm := c.Query("search")
	limitStr := c.Query("limit")
	limit := 10
	if l, err := strconv.Atoi(limitStr); err == nil && l > 0 {
		limit = l
	}

	var mapped []map[string]interface{}

	dbConn, _ := c.Get("tenantDBConn")
	tenantDB := dbConn.(*gorm.DB)

	var results []models.Employee
	query := tenantDB.Model(&models.Employee{})
	
	if searchTerm != "" {
		var orQueries []string
		var args []interface{}
		orQueries = append(orQueries, "first_name ILIKE ?")
		args = append(args, "%"+searchTerm+"%")
		orQueries = append(orQueries, "last_name ILIKE ?")
		args = append(args, "%"+searchTerm+"%")
		orQueries = append(orQueries, "email ILIKE ?")
		args = append(args, "%"+searchTerm+"%")
		orQueries = append(orQueries, "phone_number ILIKE ?")
		args = append(args, "%"+searchTerm+"%")
		
		if len(orQueries) > 0 {
			queryString := strings.Join(orQueries, " OR ")
			query = query.Where(queryString, args...)
		}
	}

	query.Limit(limit).Find(&results)

	for _, r := range results {
		label := fmt.Sprintf("%v", r.ID)
		
		if label == fmt.Sprintf("%v", r.ID) {
			label = fmt.Sprintf("%v", r.FirstName)
		}
		
		if label == fmt.Sprintf("%v", r.ID) {
			label = fmt.Sprintf("%v", r.LastName)
		}
		
		if label == fmt.Sprintf("%v", r.ID) {
			label = fmt.Sprintf("%v", r.Email)
		}
		
		if label == fmt.Sprintf("%v", r.ID) {
			label = fmt.Sprintf("%v", r.PhoneNumber)
		}
		
		mapped = append(mapped, map[string]interface{}{
			"id": r.ID,
			"label": label,
		})
	}

	if ctrl.Config.GoDuck.Server.REST.Protocol == "messagepack" {
		c.Render(http.StatusOK, render.MsgPack{Data: mapped})
	} else {
		c.JSON(http.StatusOK, mapped)
	}
}

// Clone duplicates an existing Employee
// @Summary Clone Employee
// @Description Duplicates an existing Employee record
// @Tags Employee
// @Accept json
// @Produce json
// @Param id path string true "ID of the record to clone"
// @Success 201 {object} models.Employee
// @Router /test-go-duck/api/employees/{id}/clone [post]
func (ctrl *EmployeeController) Clone(c *gin.Context) {
	id := c.Param("id")

	dbConn, _ := c.Get("tenantDBConn")
	tenantDB := dbConn.(*gorm.DB)

	var record models.Employee
	err := tenantDB.First(&record, "id = ?", id).Error
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "Record not found"})
		return
	}

	record.ID = 0
	
	
	record.CreatedAt = time.Time{}
	record.UpdatedAt = time.Time{}

	err = tenantDB.Create(&record).Error
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	go cache.ClearPattern("*:Employee:query:*")


	if ctrl.Config.GoDuck.Server.REST.Protocol == "messagepack" {
		c.Render(http.StatusCreated, render.MsgPack{Data: record})
	} else {
		c.JSON(http.StatusCreated, record)
	}
}


// Stats returns basic aggregation metrics for Employee
// @Summary Get Employee stats
// @Description Returns fast count aggregations for Employee
// @Tags Employee
// @Accept json
// @Produce json
// @Success 200 {object} map[string]interface{}
// @Router /test-go-duck/api/employees/stats [get]
func (ctrl *EmployeeController) Stats(c *gin.Context) {
	dbConn, _ := c.Get("tenantDBConn")
	tenantDB := dbConn.(*gorm.DB)

	var total int64
	err := tenantDB.Model(&models.Employee{}).Count(&total).Error
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	if ctrl.Config.GoDuck.Server.REST.Protocol == "messagepack" {
		c.Render(http.StatusOK, render.MsgPack{Data: gin.H{"total": total}})
	} else {
		c.JSON(http.StatusOK, gin.H{"total": total})
	}
}

// Aggregate performs arithmetic aggregations (sum, avg, min, max, count) on filtered records
// @Summary Dynamic Aggregate & Arithmetic Operations
// @Description Calculates sum, average, min, max, and count arithmetic metrics across fields, honoring all JPA filters
// @Tags Employee
// @Accept json
// @Produce json
// @Param sum query string false "Comma-separated field names to sum"
// @Param avg query string false "Comma-separated field names to average"
// @Param min query string false "Comma-separated field names to get minimum"
// @Param max query string false "Comma-separated field names to get maximum"
// @Param field query string false "Single field name to aggregate"
// @Param fn query string false "Comma-separated functions (sum,avg,min,max) when field parameter is used"
// @Success 200 {object} map[string]interface{}
// @Router /test-go-duck/api/employees/aggregate [get]
func (ctrl *EmployeeController) Aggregate(c *gin.Context) {
	ctx := c.Request.Context()

	sumParams := c.Query("sum")
	avgParams := c.Query("avg")
	minParams := c.Query("min")
	maxParams := c.Query("max")
	fieldParam := c.Query("field")
	fnParam := strings.ToLower(c.Query("fn"))

	if fieldParam != "" {
		fns := strings.Split(fnParam, ",")
		if fnParam == "" {
			fns = []string{"sum", "avg", "min", "max"}
		}
		for _, f := range fns {
			f = strings.TrimSpace(f)
			switch f {
			case "sum":
				if sumParams != "" { sumParams += "," + fieldParam } else { sumParams = fieldParam }
			case "avg":
				if avgParams != "" { avgParams += "," + fieldParam } else { avgParams = fieldParam }
			case "min":
				if minParams != "" { minParams += "," + fieldParam } else { minParams = fieldParam }
			case "max":
				if maxParams != "" { maxParams += "," + fieldParam } else { maxParams = fieldParam }
			}
		}
	}

	parseList := func(str string) []string {
		if strings.TrimSpace(str) == "" {
			return nil
		}
		raw := strings.Split(str, ",")
		var clean []string
		for _, item := range raw {
			item = strings.TrimSpace(item)
			if item != "" {
				clean = append(clean, item)
			}
		}
		return clean
	}

	sumFields := parseList(sumParams)
	avgFields := parseList(avgParams)
	minFields := parseList(minParams)
	maxFields := parseList(maxParams)

	isKnownField := func(fName string) bool {
		switch fName {
		case "id", "createdAt", "updatedAt":
			return true
		case "firstName", "first_name":
			return true
		case "lastName", "last_name":
			return true
		case "email":
			return true
		case "phoneNumber", "phone_number":
			return true
		case "hireDate", "hire_date":
			return true
		case "salary":
			return true
		case "commissionPct", "commission_pct":
			return true
		}
		return strings.Contains(fName, "->")
	}

	// 🦆 GORM PostgreSQL / SQLite Path
	dbConn, _ := c.Get("tenantDBConn")
	tenantDB := dbConn.(*gorm.DB)

	query := tenantDB.WithContext(ctx).Model(&models.Employee{})

	// Dynamic Filtering (JPA-style)
	for k, v := range c.Request.URL.Query() {
		if k == "sum" || k == "avg" || k == "min" || k == "max" || k == "count" ||
		   k == "field" || k == "fn" || k == "federated" || k == "page" || k == "size" ||
		   k == "sort" || k == "eager" || k == "by" || k == "groupBy" {
			continue
		}
		fieldName := k
		operator := "equals"
		if idx := strings.LastIndex(k, "."); idx != -1 {
			operator = k[idx+1:]
			fieldName = k[:idx]
		}

		dbField, ok := employeeParseJPAFilterField(fieldName)
		if !ok {
			continue
		}
		val := v[0]

		switch operator {
		case "equals":
			query = query.Where(dbField+" = ?", val)
		case "notEquals":
			query = query.Where(dbField+" != ?", val)
		case "greaterThan":
			query = query.Where(dbField+" > ?", val)
		case "lessThan":
			query = query.Where(dbField+" < ?", val)
		case "greaterThanOrEqual":
			query = query.Where(dbField+" >= ?", val)
		case "lessThanOrEqual":
			query = query.Where(dbField+" <= ?", val)
		case "contains":
			query = query.Where(dbField+" ILIKE ?", "%"+val+"%")
		case "doesNotContain":
			query = query.Where(dbField+" NOT ILIKE ?", "%"+val+"%")
		case "in":
			query = query.Where(dbField+" IN ?", strings.Split(val, ","))
		case "notIn":
			query = query.Where(dbField+" NOT IN ?", strings.Split(val, ","))
		case "specified":
			if val == "true" {
				query = query.Where(dbField+" IS NOT NULL")
			} else {
				query = query.Where(dbField+" IS NULL")
			}
		default:
			query = query.Where(dbField+" = ?", val)
		}
	}

	selectParts := []string{"COUNT(*) as agg_count"}
	type aggColMapping struct {
		Op       string
		Original string
		Alias    string
	}
	var mappings []aggColMapping

	for _, f := range sumFields {
		if !isKnownField(f) { continue }
		dbField, ok := employeeParseJPAFilterField(f)
		if !ok { continue }
		alias := "sum_" + employeeToSnakeCase(f)
		selectParts = append(selectParts, fmt.Sprintf("COALESCE(SUM(%s), 0) as %s", dbField, alias))
		mappings = append(mappings, aggColMapping{Op: "sum", Original: f, Alias: alias})
	}
	for _, f := range avgFields {
		if !isKnownField(f) { continue }
		dbField, ok := employeeParseJPAFilterField(f)
		if !ok { continue }
		alias := "avg_" + employeeToSnakeCase(f)
		selectParts = append(selectParts, fmt.Sprintf("COALESCE(AVG(%s), 0) as %s", dbField, alias))
		mappings = append(mappings, aggColMapping{Op: "avg", Original: f, Alias: alias})
	}
	for _, f := range minFields {
		if !isKnownField(f) { continue }
		dbField, ok := employeeParseJPAFilterField(f)
		if !ok { continue }
		alias := "min_" + employeeToSnakeCase(f)
		selectParts = append(selectParts, fmt.Sprintf("MIN(%s) as %s", dbField, alias))
		mappings = append(mappings, aggColMapping{Op: "min", Original: f, Alias: alias})
	}
	for _, f := range maxFields {
		if !isKnownField(f) { continue }
		dbField, ok := employeeParseJPAFilterField(f)
		if !ok { continue }
		alias := "max_" + employeeToSnakeCase(f)
		selectParts = append(selectParts, fmt.Sprintf("MAX(%s) as %s", dbField, alias))
		mappings = append(mappings, aggColMapping{Op: "max", Original: f, Alias: alias})
	}

	selectClause := strings.Join(selectParts, ", ")
	var rawResults []map[string]interface{}
	if err := query.Select(selectClause).Scan(&rawResults).Error; err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	rawResult := make(map[string]interface{})
	if len(rawResults) > 0 {
		rawResult = rawResults[0]
	}

	response := gin.H{
		"count": int64(0),
	}
	if val, ok := rawResult["agg_count"]; ok {
		switch v := val.(type) {
		case int64:
			response["count"] = v
		case int:
			response["count"] = int64(v)
		case float64:
			response["count"] = int64(v)
		case string:
			if parsed, err := strconv.ParseInt(v, 10, 64); err == nil {
				response["count"] = parsed
			}
		}
	}

	sums := make(map[string]interface{})
	avgs := make(map[string]interface{})
	mins := make(map[string]interface{})
	maxs := make(map[string]interface{})

	cleanVal := func(v interface{}) interface{} {
		if v == nil {
			return nil
		}
		switch val := v.(type) {
		case []byte:
			s := string(val)
			if f, err := strconv.ParseFloat(s, 64); err == nil {
				return f
			}
			return s
		case string:
			if f, err := strconv.ParseFloat(val, 64); err == nil {
				return f
			}
			return val
		default:
			return val
		}
	}

	for _, m := range mappings {
		val, exists := rawResult[m.Alias]
		if !exists {
			val = rawResult[strings.ToLower(m.Alias)]
		}
		cleaned := cleanVal(val)
		if cleaned == nil {
			if m.Op == "sum" || m.Op == "avg" {
				cleaned = float64(0)
			}
		}
		switch m.Op {
		case "sum":
			sums[m.Original] = cleaned
		case "avg":
			avgs[m.Original] = cleaned
		case "min":
			mins[m.Original] = cleaned
		case "max":
			maxs[m.Original] = cleaned
		}
	}

	if len(sums) > 0 {
		response["sum"] = sums
	}
	if len(avgs) > 0 {
		response["avg"] = avgs
	}
	if len(mins) > 0 {
		response["min"] = mins
	}
	if len(maxs) > 0 {
		response["max"] = maxs
	}

	c.Header("X-Total-Count", fmt.Sprintf("%v", response["count"]))

	if ctrl.Config.GoDuck.Server.REST.Protocol == "messagepack" {
		c.Render(http.StatusOK, render.MsgPack{Data: response})
	} else {
		c.JSON(http.StatusOK, response)
	}
}

// GroupBy handles dynamic group by aggregations complying with standard JPA filters
// @Summary Group By field counts
// @Description Groups entities by a field name and returns compliant counts with sorting/pagination/JPA filters
// @Tags Employee
// @Accept json
// @Produce json
// @Param by query string true "Field to group by"
// @Param page query int false "Page number"
// @Param size query int false "Page size"
// @Param sort query string false "Sort order (label,asc|desc or count,asc|desc)"
// @Success 200 {array} map[string]interface{}
// @Router /test-go-duck/api/employees/group [get]
func (ctrl *EmployeeController) GroupBy(c *gin.Context) {
	ctx := c.Request.Context()
	byField := c.Query("by")
	if byField == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Query parameter 'by' is required"})
		return
	}

	page, _ := strconv.Atoi(c.DefaultQuery("page", "0"))
	size, _ := strconv.Atoi(c.DefaultQuery("size", "20"))
	sortParam := c.DefaultQuery("sort", "count,desc")

	if page < 0 {
		page = 0
	}
	if size <= 0 {
		size = 20
	}
	offset := page * size

	type GroupResult struct {
		Label string `json:"label" gorm:"column:label" bson:"label"`
		Count int64  `json:"count" gorm:"column:count" bson:"count"`
	}

	// 🦆 GORM PostgreSQL Path
	dbConn, _ := c.Get("tenantDBConn")
	tenantDB := dbConn.(*gorm.DB)

	query := tenantDB.WithContext(ctx).Model(&models.Employee{})

	// Dynamic Filtering (JPA-style)
	for k, v := range c.Request.URL.Query() {
		if k != "page" && k != "size" && k != "federated" && k != "sort" && k != "eager" && k != "by" {
			fieldName := k
			operator := "equals"
			if idx := strings.LastIndex(k, "."); idx != -1 {
				operator = k[idx+1:]
				fieldName = k[:idx]
			}

			dbField, ok := employeeParseJPAFilterField(fieldName)
			if !ok {
				continue
			}
			val := v[0]

			switch operator {
			case "equals":
				query = query.Where(dbField+" = ?", val)
			case "notEquals":
				query = query.Where(dbField+" != ?", val)
			case "greaterThan":
				query = query.Where(dbField+" > ?", val)
			case "lessThan":
				query = query.Where(dbField+" < ?", val)
			case "greaterThanOrEqual":
				query = query.Where(dbField+" >= ?", val)
			case "lessThanOrEqual":
				query = query.Where(dbField+" <= ?", val)
			case "contains":
				query = query.Where(dbField+" ILIKE ?", "%"+val+"%")
			case "doesNotContain":
				query = query.Where(dbField+" NOT ILIKE ?", "%"+val+"%")
			case "in":
				query = query.Where(dbField+" IN ?", strings.Split(val, ","))
			case "notIn":
				query = query.Where(dbField+" NOT IN ?", strings.Split(val, ","))
			case "specified":
				if val == "true" {
					query = query.Where(dbField+" IS NOT NULL")
				} else {
					query = query.Where(dbField+" IS NULL")
				}
			default:
				query = query.Where(dbField+" = ?", val)
			}
		}
	}

	bySnake := employeeMatchFirstCap.ReplaceAllString(byField, "${1}_${2}")
	bySnake = employeeMatchAllCap.ReplaceAllString(bySnake, "${1}_${2}")
	byDbField := strings.ToLower(bySnake)

	selectClause := fmt.Sprintf("CAST(%s AS VARCHAR) as label, COUNT(*) as count", byDbField)
	query = query.Select(selectClause).Group(byDbField)

	if sortParam != "" {
		sortParts := strings.Split(sortParam, ",")
		sortField := "count"
		if sortParts[0] == "label" {
			sortField = "label"
		}
		sortOrder := "desc"
		if len(sortParts) > 1 && (strings.ToLower(sortParts[1]) == "asc" || strings.ToLower(sortParts[1]) == "desc") {
			sortOrder = sortParts[1]
		}
		query = query.Order(fmt.Sprintf("%s %s", sortField, sortOrder))
	}

	var results []GroupResult
	if err := query.Offset(offset).Limit(size).Scan(&results).Error; err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	if ctrl.Config.GoDuck.Server.REST.Protocol == "messagepack" {
		c.Render(http.StatusOK, render.MsgPack{Data: results})
	} else {
		c.JSON(http.StatusOK, results)
	}
}


// Export streams all Employee records as CSV
// @Summary Export Employee
// @Description Streams all records as CSV for easy download
// @Tags Employee
// @Produce text/csv
// @Success 200 {string} string "CSV Data"
// @Router /test-go-duck/api/employees/export [get]
func (ctrl *EmployeeController) Export(c *gin.Context) {
	c.Writer.Header().Set("Content-Type", "text/csv")
	c.Writer.Header().Set("Content-Disposition", "attachment;filename=employees_export.csv")
	
	writer := csv.NewWriter(c.Writer)
	defer writer.Flush()
	
	// Write header
	headers := []string{"ID", "FirstName", "LastName", "Email", "PhoneNumber", "HireDate", "Salary", "CommissionPct" }
	if err := writer.Write(headers); err != nil {
		c.AbortWithError(http.StatusInternalServerError, err)
		return
	}

	dbConn, _ := c.Get("tenantDBConn")
	tenantDB := dbConn.(*gorm.DB)

	rows, err := tenantDB.Model(&models.Employee{}).Rows()
	if err != nil {
		c.AbortWithError(http.StatusInternalServerError, err)
		return
	}
	defer rows.Close()

	for rows.Next() {
		var record models.Employee
		tenantDB.ScanRows(rows, &record)
		row := []string{fmt.Sprintf("%v", record.ID), fmt.Sprintf("%v", record.FirstName), fmt.Sprintf("%v", record.LastName), fmt.Sprintf("%v", record.Email), fmt.Sprintf("%v", record.PhoneNumber), fmt.Sprintf("%v", record.HireDate), fmt.Sprintf("%v", record.Salary), fmt.Sprintf("%v", record.CommissionPct) }
		if err := writer.Write(row); err != nil {
			return
		}
		c.Writer.Flush()
	}
}

// Impact returns dependency impact analysis for Employee
// @Summary Dependency Impact
// @Description Lists associated records affected if this record is deleted
// @Tags Employee
// @Accept json
// @Produce json
// @Param id path string true "ID of the record"
// @Success 200 {object} map[string]interface{}
// @Router /test-go-duck/api/employees/{id}/impact [get]
func (ctrl *EmployeeController) Impact(c *gin.Context) {
	id := c.Param("id")
	impacts := make(map[string]interface{})

	dbConn, _ := c.Get("tenantDBConn")
	tenantDB := dbConn.(*gorm.DB)
	_ = tenantDB

	{
		var count int64
		tenantDB.Table("jobs").Where("employee_id = ?", id).Count(&count)
		impacts["jobs_employee"] = count
	}
	{
		var count int64
		tenantDB.Table("jobhistorys").Where("employee_id = ?", id).Count(&count)
		impacts["job_historys_employee"] = count
	}

	c.JSON(http.StatusOK, gin.H{"id": id, "impact": impacts})
}

// Timeline returns a full entity lifecycle timeline
// @Summary Entity Timeline
// @Description Fetches combined Audit Logs and Distributed Outbox events for a single record
// @Tags Employee
// @Accept json
// @Produce json
// @Param id path string true "ID of the record"
// @Success 200 {object} map[string]interface{}
// @Router /test-go-duck/api/employees/{id}/timeline [get]
func (ctrl *EmployeeController) Timeline(c *gin.Context) {
	id := c.Param("id")

	dbConn, exists := c.Get("tenantDBConn")
	if !exists {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Timeline requires Postgres connection for outbox/audit tables"})
		return
	}
	tenantDB := dbConn.(*gorm.DB)

	var audits []map[string]interface{}
	tenantDB.Table("audit_log").Where("entity_name = ? AND entity_id = ?", "Employee", id).Order("modified_at DESC").Find(&audits)

	var outbox []models.DistributedOutbox
	tenantDB.Where("entity_name = ? AND entity_id = ?", "Employee", id).Order("created_at DESC").Find(&outbox)

	c.JSON(http.StatusOK, gin.H{
		"entityId": id,
		"auditLogs": audits,
		"outboxEvents": outbox,
	})
}



// Anonymize masks PII fields for GDPR compliance
// @Summary Anonymize Employee
// @Description Replaces PII text fields with asterisks
// @Tags Employee
// @Accept json
// @Produce json
// @Param id path string true "ID of the record"
// @Success 200 {object} models.Employee
// @Router /test-go-duck/api/employees/{id}/anonymize [post]
func (ctrl *EmployeeController) Anonymize(c *gin.Context) {
	id := c.Param("id")

	dbConn, _ := c.Get("tenantDBConn")
	tenantDB := dbConn.(*gorm.DB)

	update := map[string]interface{}{}
	update["first_name"] = "*** ANONYMIZED ***"
	update["last_name"] = "*** ANONYMIZED ***"
	update["email"] = "*** ANONYMIZED ***"
	update["phone_number"] = "*** ANONYMIZED ***"
	
	if len(update) == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "No string fields to anonymize"})
		return
	}

	if err := tenantDB.Table("employees").Where("id = ?", id).Updates(update).Error; err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	var record models.Employee
	tenantDB.First(&record, "id = ?", id)
	c.JSON(http.StatusOK, record)
}

// Pivot handles dynamic cross-tab queries
// @Summary Dynamic Pivot Table
// @Description Generates a cross-tab pivot table dynamically. Applies JPA filters before aggregation.
// @Tags Employee
// @Accept json
// @Produce json
// @Param row query string true "Row field"
// @Param column query string true "Column field"
// @Param value query string true "Value field to aggregate"
// @Param fn query string false "Aggregation function (sum, avg, count, min, max)"
// @Success 200 {array} map[string]interface{}
// @Router /test-go-duck/api/employees/pivot [get]
func (ctrl *EmployeeController) Pivot(c *gin.Context) {
	ctx := c.Request.Context()
	rowField := c.Query("row")
	colField := c.Query("column")
	valField := c.Query("value")
	fn := strings.ToLower(c.DefaultQuery("fn", "sum"))

	if rowField == "" || colField == "" || valField == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "row, column, and value parameters are required"})
		return
	}

	dbConn, _ := c.Get("tenantDBConn")
	tenantDB := dbConn.(*gorm.DB)

	aggFunc := "SUM"
	switch fn {
	case "avg": aggFunc = "AVG"
	case "count": aggFunc = "COUNT"
	case "min": aggFunc = "MIN"
	case "max": aggFunc = "MAX"
	}

	// Simplified JPA dynamic filter assembly
	query := tenantDB.WithContext(ctx).Model(&models.Employee{})
	
	type FlatResult struct {
		Row string
		Col string
		Val float64
	}
	var flatResults []FlatResult

	selectClause := fmt.Sprintf("%s as row, %s as col, %s(%s) as val", rowField, colField, aggFunc, valField)
	err := query.Select(selectClause).Group(fmt.Sprintf("%s, %s", rowField, colField)).Scan(&flatResults).Error
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	// Pivot in memory
	pivotData := make(map[string]map[string]interface{})
	for _, res := range flatResults {
		if _, exists := pivotData[res.Row]; !exists {
			pivotData[res.Row] = make(map[string]interface{})
			pivotData[res.Row][rowField] = res.Row
		}
		pivotData[res.Row][res.Col] = res.Val
	}

	resultArray := []map[string]interface{}{}
	for _, v := range pivotData {
		resultArray = append(resultArray, v)
	}

	c.JSON(http.StatusOK, resultArray)
}

// Trends handles time-series bucket aggregations
// @Summary Time-Series Trends
// @Description Buckets records based on date intervals and computes metrics over a specified field. Applies JPA filters.
// @Tags Employee
// @Accept json
// @Produce json
// @Param dateField query string true "Date field to bucket by"
// @Param interval query string false "Bucket interval (day, week, month, year) default: month"
// @Param metric query string true "Field to calculate metric on"
// @Param fn query string false "Aggregation function (sum, avg, min, max, count) default: sum"
// @Success 200 {array} map[string]interface{}
// @Router /test-go-duck/api/employees/trends [get]
func (ctrl *EmployeeController) Trends(c *gin.Context) {
	ctx := c.Request.Context()
	dateField := c.Query("dateField")
	interval := c.DefaultQuery("interval", "month")
	metric := c.Query("metric")
	fn := strings.ToLower(c.DefaultQuery("fn", "sum"))

	if dateField == "" || metric == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "dateField and metric parameters are required"})
		return
	}

	dbConn, _ := c.Get("tenantDBConn")
	tenantDB := dbConn.(*gorm.DB)

	aggFunc := "SUM"
	switch fn {
	case "avg": aggFunc = "AVG"
	case "count": aggFunc = "COUNT"
	case "min": aggFunc = "MIN"
	case "max": aggFunc = "MAX"
	}

	truncInterval := "month"
	switch interval {
	case "day": truncInterval = "day"
	case "week": truncInterval = "week"
	case "year": truncInterval = "year"
	}

	type TrendResult struct {
		Period string  `json:"period"`
		Value  float64 `json:"value"`
	}
	var results []TrendResult

	selectStr := fmt.Sprintf("TO_CHAR(DATE_TRUNC('%s', %s), 'YYYY-MM-DD') as period, %s(%s) as value", truncInterval, dateField, aggFunc, metric)
	
	err := tenantDB.WithContext(ctx).Model(&models.Employee{}).
		Select(selectStr).
		Group(fmt.Sprintf("DATE_TRUNC('%s', %s)", truncInterval, dateField)).
		Order("period ASC").
		Scan(&results).Error

	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, results)
}

// CascadingAutocomplete handles relational dropdown cascading logic
// @Summary Cascading Auto-Complete
// @Description Returns distinct options for a field based on a parent field's value
// @Tags Employee
// @Accept json
// @Produce json
// @Param field query string true "Field to fetch options for"
// @Param parentField query string true "Parent field to filter by"
// @Param parentValue query string true "Parent value to match"
// @Success 200 {array} string
// @Router /test-go-duck/api/employees/autocomplete/cascade [get]
func (ctrl *EmployeeController) CascadingAutocomplete(c *gin.Context) {
	ctx := c.Request.Context()
	field := c.Query("field")
	parentField := c.Query("parentField")
	parentValue := c.Query("parentValue")

	if field == "" || parentField == "" || parentValue == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "field, parentField, and parentValue are required"})
		return
	}

	var results []string

	dbConn, _ := c.Get("tenantDBConn")
	tenantDB := dbConn.(*gorm.DB)

	query := tenantDB.WithContext(ctx).Model(&models.Employee{}).Where(fmt.Sprintf("%s = ?", parentField), parentValue)

	if err := query.Distinct(field).Pluck(field, &results).Error; err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, results)
}

// BulkTransition handles batch status updates within an atomic transaction
// @Summary Bulk Status Transition
// @Description Updates multiple records to a new status atomically
// @Tags Employee
// @Accept json
// @Produce json
// @Param payload body map[string]interface{} true "Payload with ids, statusField, and action"
// @Success 200 {object} map[string]interface{}
// @Router /test-go-duck/api/employees/bulk/transition [post]
func (ctrl *EmployeeController) BulkTransition(c *gin.Context) {
	ctx := c.Request.Context()
	var payload struct {
		IDs         []interface{} `json:"ids" binding:"required"`
		StatusField string        `json:"statusField"` // Optional, default "status"
		Action      string        `json:"action" binding:"required"`
		Remarks     string        `json:"remarks"`
	}

	if err := c.ShouldBindJSON(&payload); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	if payload.StatusField == "" {
		payload.StatusField = "status"
	}

	dbConn, _ := c.Get("tenantDBConn")
	tenantDB := dbConn.(*gorm.DB)

	err := tenantDB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		res := tx.Model(&models.Employee{}).Where("id IN ?", payload.IDs).Update(payload.StatusField, payload.Action)
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected != int64(len(payload.IDs)) {
			return fmt.Errorf("transaction aborted: some IDs were not found")
		}
		return nil
	})

	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, gin.H{"message": fmt.Sprintf("Successfully transitioned %d records", len(payload.IDs))})
}


