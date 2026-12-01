package controllers

import (
	"fmt"
	"net/http"
	"strings"

	"go-duck-hybrid-test/ai"
	"go-duck-hybrid-test/config"
	"github.com/gin-gonic/gin"
	"github.com/gin-gonic/gin/render"
	"gorm.io/gorm"
)

type AIController struct {
	Config *config.Config
}

// Ask translates natural language to raw SQL and executes it across all tables
// @Summary Global AI Semantic Query
// @Description Uses LLM to translate prompt into a raw SQL query and returns the database records
// @Tags System
// @Accept json
// @Produce json
// @Param payload body ai.AskQueryRequest true "Prompt"
// @Success 200 {array} map[string]interface{}
// @Router /test-go-duck/api/ask [post]
func (ctrl *AIController) Ask(c *gin.Context) {
	var req ai.AskQueryRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	dbConn, exists := c.Get("tenantDBConn")
	if !exists {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Database connection not found in context"})
		return
	}
	tenantDB := dbConn.(*gorm.DB)

	dbType := "PostgreSQL"
	var results []map[string]interface{}
	var generatedQuery string
	var err error

	maxRetries := 3
	currentPrompt := req.Prompt

	for i := 0; i < maxRetries; i++ {
		generatedQuery, err = ai.GenerateDatabaseQuery(currentPrompt, dbType)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": "AI Translation failed: " + err.Error()})
			return
		}

		fmt.Println(fmt.Sprintf("[AI] Attempt %d: Generated Global Query -> %s", i+1, generatedQuery))

		// Strict guardrail to enforce READ-ONLY queries
		upperQuery := strings.ToUpper(strings.TrimSpace(generatedQuery))
		if !strings.HasPrefix(upperQuery, "SELECT") {
			c.JSON(http.StatusForbidden, gin.H{"error": "Only SELECT queries are allowed for security reasons"})
			return
		}

		err = tenantDB.Raw(generatedQuery).Scan(&results).Error
		if err == nil {
			break // Success!
		}

		fmt.Println("[AI] Query Execution Failed:", err.Error())
		if i < maxRetries-1 {
			// Auto-Heal: Tune the prompt for the next iteration by feeding the error back
			currentPrompt = fmt.Sprintf("My original request was: '%s'. You generated this SQL: '%s'. However, executing this SQL resulted in the following database error: '%s'. Please fix the SQL and return ONLY the corrected SQL query.", req.Prompt, generatedQuery, err.Error())
		} else {
			c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to execute AI generated query after retries: " + err.Error()})
			return
		}
	}

	if ctrl.Config.GoDuck.Server.REST.Protocol == "messagepack" {
		c.Render(http.StatusOK, render.MsgPack{Data: results})
	} else {
		c.JSON(http.StatusOK, results)
	}
}
