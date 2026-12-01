// @go-duck-preserve
// You can modify this file to intercept CRUD operations for Region.
// This file will not be overwritten by subsequent CLI generations unless you use the --reset flag.

package interceptors

import (
	"go-duck-hybrid-test/models"
	"github.com/gin-gonic/gin"
)

// BeforeRegionCreate intercepts before a new Region is inserted into the database.
// Returning an error will abort the operation and return a 400 Bad Request to the client.
func BeforeRegionCreate(c *gin.Context, entity *models.Region) error {
	// Add your custom logic here
	return nil
}

// AfterRegionCreate intercepts after a new Region is successfully inserted.
func AfterRegionCreate(c *gin.Context, entity *models.Region) {
	// Add your custom logic here
}

// BeforeRegionUpdate intercepts before a Region is fully updated (PUT).
func BeforeRegionUpdate(c *gin.Context, entity *models.Region) error {
	// Add your custom logic here
	return nil
}

// AfterRegionUpdate intercepts after a Region is successfully updated.
func AfterRegionUpdate(c *gin.Context, entity *models.Region) {
	// Add your custom logic here
}

// BeforeRegionPatch intercepts before a Region is partially updated (PATCH).
func BeforeRegionPatch(c *gin.Context, id string, updates map[string]interface{}) error {
	// Add your custom logic here
	return nil
}

// AfterRegionPatch intercepts after a Region is successfully patched.
func AfterRegionPatch(c *gin.Context, id string) {
	// Add your custom logic here
}

// BeforeRegionDelete intercepts before a Region is deleted.
func BeforeRegionDelete(c *gin.Context, id string) error {
	// Add your custom logic here
	return nil
}

// AfterRegionDelete intercepts after a Region is successfully deleted.
func AfterRegionDelete(c *gin.Context, id string) {
	// Add your custom logic here
}
