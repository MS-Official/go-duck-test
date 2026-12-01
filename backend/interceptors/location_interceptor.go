// @go-duck-preserve
// You can modify this file to intercept CRUD operations for Location.
// This file will not be overwritten by subsequent CLI generations unless you use the --reset flag.

package interceptors

import (
	"go-duck-hybrid-test/models"
	"github.com/gin-gonic/gin"
)

// BeforeLocationCreate intercepts before a new Location is inserted into the database.
// Returning an error will abort the operation and return a 400 Bad Request to the client.
func BeforeLocationCreate(c *gin.Context, entity *models.Location) error {
	// Add your custom logic here
	return nil
}

// AfterLocationCreate intercepts after a new Location is successfully inserted.
func AfterLocationCreate(c *gin.Context, entity *models.Location) {
	// Add your custom logic here
}

// BeforeLocationUpdate intercepts before a Location is fully updated (PUT).
func BeforeLocationUpdate(c *gin.Context, entity *models.Location) error {
	// Add your custom logic here
	return nil
}

// AfterLocationUpdate intercepts after a Location is successfully updated.
func AfterLocationUpdate(c *gin.Context, entity *models.Location) {
	// Add your custom logic here
}

// BeforeLocationPatch intercepts before a Location is partially updated (PATCH).
func BeforeLocationPatch(c *gin.Context, id string, updates map[string]interface{}) error {
	// Add your custom logic here
	return nil
}

// AfterLocationPatch intercepts after a Location is successfully patched.
func AfterLocationPatch(c *gin.Context, id string) {
	// Add your custom logic here
}

// BeforeLocationDelete intercepts before a Location is deleted.
func BeforeLocationDelete(c *gin.Context, id string) error {
	// Add your custom logic here
	return nil
}

// AfterLocationDelete intercepts after a Location is successfully deleted.
func AfterLocationDelete(c *gin.Context, id string) {
	// Add your custom logic here
}
