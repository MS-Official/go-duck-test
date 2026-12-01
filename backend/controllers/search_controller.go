
package controllers

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"regexp"

	"github.com/gin-gonic/gin"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"gorm.io/gorm"
)

// Ensure context import is used even if no Mongo path is triggered at runtime
var _ context.Context

type SearchController struct {
	DB          *gorm.DB
	MongoClient *mongo.Client
}

var safeIdentifier = regexp.MustCompile("^[a-zA-Z0-9_]+$")

func toSnakeCase(str string) string {
	var matchFirstCap = regexp.MustCompile("(.)([A-Z][a-z]+)")
	var matchAllCap   = regexp.MustCompile("([a-z0-9])([A-Z])")
	snake := matchFirstCap.ReplaceAllString(str, "1_2")
	snake = matchAllCap.ReplaceAllString(snake, "1_2")
	return strings.ToLower(snake)
}

// parseFilterKey resolves a JPA-style filter's raw field-name portion into a
// safe SQL column or JSONB-path expression. Mirrors the equivalent helper
// generated into every entity controller (see templates/go/controller.go.hbs)
// for consistency across the main CRUD API and this generic RPC layer.
//
//   - a plain column name, snake_cased and quoted: "someTable" -> ""some_table""
//   - a JSONB path using "->" between segments, arbitrarily deep:
//     "metadata->status" or "metadata->a->b" -> ""metadata"#>>'{status}'" /
//     ""metadata"#>>'{a,b}'" (Postgres's #>> path operator, not chained
//     ->/->>, so nesting depth is unlimited in one expression; always
//     extracted as text so the operator switch below works unchanged)
//
// Every raw segment must match safeIdentifier or this returns ok=false --
// segments come straight from the query string and, unlike the bound value,
// are spliced directly into a raw SQL fragment via GORM's Where(string,
// args...), so an unvalidated segment is a SQL injection vector.
func parseFilterKey(rawKey string) (string, bool) {
	if strings.Contains(rawKey, "->") {
		segments := strings.Split(rawKey, "->")
		for _, seg := range segments {
			if !safeIdentifier.MatchString(seg) {
				return "", false
			}
		}
		column := toSnakeCase(segments[0])
		return fmt.Sprintf("%q#>>'{%s}'", column, strings.Join(segments[1:], ",")), true
	}
	if !safeIdentifier.MatchString(rawKey) {
		return "", false
	}
	return fmt.Sprintf("%q", toSnakeCase(rawKey)), true
}

func applyFilters(c *gin.Context, query *gorm.DB) *gorm.DB {
	params := c.Request.URL.Query()
	for key, values := range params {
		if key == "order" || key == "limit" || key == "offset" || key == "select" || key == "onA" || key == "onB" || key == "type" {
			continue
		}

		// Determine JPA Operator
		operator := "equals"
		rawKey := key
		if idx := strings.LastIndex(key, "."); idx != -1 {
			operator = key[idx+1:]
			rawKey = key[:idx]
		}

		processedKey, ok := parseFilterKey(rawKey)
		if !ok {
			continue
		}

		for _, val := range values {
			switch operator {
			case "equals":
				query = query.Where(processedKey+" = ?", val)
			case "notEquals":
				query = query.Where(processedKey+" != ?", val)
			case "greaterThan":
				query = query.Where(processedKey+" > ?", val)
			case "lessThan":
				query = query.Where(processedKey+" < ?", val)
			case "greaterThanOrEqual":
				query = query.Where(processedKey+" >= ?", val)
			case "lessThanOrEqual":
				query = query.Where(processedKey+" <= ?", val)
			case "contains":
				query = query.Where(processedKey+" ILIKE ?", "%"+val+"%")
			case "doesNotContain":
				query = query.Where(processedKey+" NOT ILIKE ?", "%"+val+"%")
			case "in":
				query = query.Where(processedKey+" IN ?", strings.Split(val, ","))
			case "notIn":
				query = query.Where(processedKey+" NOT IN ?", strings.Split(val, ","))
			case "specified":
				if val == "true" {
					query = query.Where(processedKey+" IS NOT NULL")
				} else {
					query = query.Where(processedKey+" IS NULL")
				}
			default:
				query = query.Where(processedKey+" = ?", val)
			}
		}
	}

	// Apply Sorting
	if order := c.Query("order"); order != "" {
		parts := strings.SplitN(order, ".", 2)
		field := parts[0]
		direction := "asc"
		if len(parts) > 1 {
			direction = parts[1]
		}
		query = query.Order(fmt.Sprintf("%s %s", field, direction))
	}

	// Apply Pagination
	if limit := c.Query("limit"); limit != "" {
		query = query.Limit(parseInt(limit, 10))
	} else {
		query = query.Limit(100) // Default limit
	}

	if offset := c.Query("offset"); offset != "" {
		query = query.Offset(parseInt(offset, 0))
	}
	
	return query
}

// GenericSearch handles PostgREST-like queries
// Syntax: /api/rpc/:table?age=gt.20&order=id.desc&limit=10&offset=0
func (sc *SearchController) GenericSearch(c *gin.Context) {
	tableName := c.Param("table")
	db := sc.DB
	if tdb, exists := c.Get("tenantDBConn"); exists {
		db = tdb.(*gorm.DB)
	}
	query := db.Table(tableName)

	query = applyFilters(c, query)

	var results []map[string]interface{}
	if err := query.Find(&results).Error; err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Search failed: " + err.Error()})
		return
	}

	c.JSON(http.StatusOK, results)
}

// DynamicJoin handles dynamic joining of two entities across GORM (PostgreSQL) and MongoDB
// Syntax: GET /api/rpc/join/:entityA/:entityB?onA=fieldA&onB=fieldB&type=multiple|single
func (sc *SearchController) DynamicJoin(c *gin.Context) {
	ctx := c.Request.Context()
	entityA := c.Param("entityA")
	entityB := c.Param("entityB")
	onA := c.Query("onA")
	onB := c.Query("onB")
	joinType := c.Query("type") // "multiple" (default) or "single"

	if onA == "" || onB == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "onA and onB query parameters are required"})
		return
	}

	// ---- MongoDB Path ----
	if mongoDB, exists := c.Get("tenantMongoDB"); exists {
		tenantDB := mongoDB.(*mongo.Database)

		// Step 1: Build Entity A filter from query params (JPA-style)
		filterA := bson.M{}
		for k, v := range c.Request.URL.Query() {
			if k == "onA" || k == "onB" || k == "type" || k == "order" || k == "limit" || k == "offset" || k == "select" {
				continue
			}
			fieldName := k
			operator := "equals"
			if idx := strings.LastIndex(k, "."); idx != -1 {
				operator = k[idx+1:]
				fieldName = k[:idx]
			}
			val := v[0]
			switch operator {
			case "equals":
				filterA[fieldName] = val
			case "notEquals":
				filterA[fieldName] = bson.M{"$ne": val}
			case "contains":
				filterA[fieldName] = bson.M{"$regex": val, "$options": "i"}
			case "doesNotContain":
				filterA[fieldName] = bson.M{"$not": bson.M{"$regex": val, "$options": "i"}}
			case "greaterThan":
				filterA[fieldName] = bson.M{"$gt": val}
			case "lessThan":
				filterA[fieldName] = bson.M{"$lt": val}
			case "greaterThanOrEqual":
				filterA[fieldName] = bson.M{"$gte": val}
			case "lessThanOrEqual":
				filterA[fieldName] = bson.M{"$lte": val}
			case "in":
				filterA[fieldName] = bson.M{"$in": strings.Split(val, ",")}
			case "notIn":
				filterA[fieldName] = bson.M{"$nin": strings.Split(val, ",")}
			case "specified":
				if val == "true" {
					filterA[fieldName] = bson.M{"$exists": true, "$ne": nil}
				} else {
					filterA[fieldName] = bson.M{"$exists": false}
				}
			default:
				filterA[fieldName] = val
			}
		}

		cursorA, err := tenantDB.Collection(entityA).Find(ctx, filterA)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to fetch " + entityA + ": " + err.Error()})
			return
		}
		var resultsA []map[string]interface{}
		cursorA.All(ctx, &resultsA)

		if len(resultsA) == 0 {
			c.Header("X-Total-Count", "0")
			c.JSON(http.StatusOK, []interface{}{})
			return
		}

		// Extract keys
		var keys []interface{}
		for _, a := range resultsA {
			if val, ok := a[onA]; ok {
				keys = append(keys, val)
			}
		}

		// Step 2: Query Entity B
		var resultsB []map[string]interface{}
		if len(keys) > 0 {
			cursorB, err := tenantDB.Collection(entityB).Find(ctx, bson.M{onB: bson.M{"$in": keys}})
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to fetch " + entityB + ": " + err.Error()})
				return
			}
			cursorB.All(ctx, &resultsB)
		}

		// Step 3: Group and Stitch (Mongo uses raw field names, no snake_case conversion)
		bMapMultiple := make(map[string][]map[string]interface{})
		bMapSingle := make(map[string]map[string]interface{})
		for _, b := range resultsB {
			if val, ok := b[onB]; ok {
				valStr := fmt.Sprintf("%v", val)
				if joinType == "single" {
					bMapSingle[valStr] = b
				} else {
					bMapMultiple[valStr] = append(bMapMultiple[valStr], b)
				}
			}
		}

		var finalResults []map[string]interface{}
		for _, a := range resultsA {
			val, ok := a[onA]
			if !ok {
				finalResults = append(finalResults, a)
				continue
			}
			valStr := fmt.Sprintf("%v", val)
			if joinType == "single" {
				bObj := bMapSingle[valStr]
				if bObj == nil {
					bObj = map[string]interface{}{}
				}
				finalResults = append(finalResults, map[string]interface{}{
					entityA: a,
					entityB: bObj,
				})
			} else {
				bList := bMapMultiple[valStr]
				if bList == nil {
					bList = []map[string]interface{}{}
				}
				a[entityB] = bList
				finalResults = append(finalResults, a)
			}
		}

		c.Header("X-Total-Count", fmt.Sprintf("%d", len(finalResults)))
		c.JSON(http.StatusOK, finalResults)
		return
	}

	// ---- GORM / PostgreSQL Path ----
	db := sc.DB
	if tdb, exists := c.Get("tenantDBConn"); exists {
		db = tdb.(*gorm.DB)
	}

	// Step 1: Query Entity A with filters applied
	queryA := db.Table(entityA)
	queryA = applyFilters(c, queryA)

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

	onASnake := toSnakeCase(onA)
	onBSnake := toSnakeCase(onB)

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
		if err := db.Table(entityB).Where(processedOnB+" IN ?", keys).Find(&resultsB).Error; err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to fetch " + entityB + ": " + err.Error()})
			return
		}
	}

	// Step 3: Group Entity B results by onB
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

	// Step 4: Assemble Final Result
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
			if bObj == nil {
				bObj = map[string]interface{}{}
			}
			wrapper := map[string]interface{}{
				entityA: a,
				entityB: bObj,
			}
			finalResults = append(finalResults, wrapper)
		} else {
			bList := bMapMultiple[valStr]
			if bList == nil {
				bList = []map[string]interface{}{}
			}
			a[entityB] = bList
			finalResults = append(finalResults, a)
		}
	}

	c.Header("X-Total-Count", fmt.Sprintf("%d", len(finalResults)))
	c.JSON(http.StatusOK, finalResults)
}

func parseInt(s string, def int) int {
	var val int
	if _, err := fmt.Sscanf(s, "%d", &val); err != nil {
		return def
	}
	return val
}
