package router

import (
	"github.com/gin-gonic/gin"
)

// setupCustomRoutes is a hook for users to register custom routes/endpoints.
// This file is PRESERVED and never overwritten by go-duck import-gdl.
func setupCustomRoutes(r *gin.Engine, api *gin.RouterGroup, openApi *gin.RouterGroup) {
	// Register your custom routes here
	// e.g.:
	// api.GET("/my-custom-endpoint", func(c *gin.Context) {
	//     c.JSON(200, gin.H{"status": "custom"})
	// })
}
