package controllers

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"go-duck-hybrid-test/config"
	"go-duck-hybrid-test/internal/search"
)

type ESSearchController struct {
	Config *config.Config
}

func NewESSearchController(cfg *config.Config) *ESSearchController {
	return &ESSearchController{Config: cfg}
}

// Search godoc
// @Summary Search entities in Elasticsearch
// @Description High-performance full-text search with fuzzy matching
// @Tags Search
// @Param entity path string true "Entity Name (e.g., car)"
// @Param q query string false "Search query (Spring-style)"
// @Produce json
// @Success 200 {object} search.SearchResult
// @Router /api/search/{entity} [get]
func (sc *ESSearchController) GlobalSearch(c *gin.Context) {
	entity := c.Param("entity")

	result, err := search.ExecuteSearch(c.Request.Context(), entity, c.Request.URL.Query(), sc.Config)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, result)
}
