// @go-duck-preserve
// You can modify this file to intercept CRUD operations for Task.
// This file will not be overwritten by subsequent CLI generations unless you use the --reset flag.

package interceptors

import (
	"go-duck-hybrid-test/models"
	"github.com/gin-gonic/gin"
)

// BeforeTaskCreate intercepts before a new Task is inserted into the database.
// Returning an error will abort the operation and return a 400 Bad Request to the client.
func BeforeTaskCreate(c *gin.Context, entity *models.Task) error {
	// Add your custom logic here
	return nil
}

// AfterTaskCreate intercepts after a new Task is successfully inserted.
func AfterTaskCreate(c *gin.Context, entity *models.Task) {
	// Add your custom logic here
}

// BeforeTaskUpdate intercepts before a Task is fully updated (PUT).
func BeforeTaskUpdate(c *gin.Context, entity *models.Task) error {
	// Add your custom logic here
	return nil
}

// AfterTaskUpdate intercepts after a Task is successfully updated.
func AfterTaskUpdate(c *gin.Context, entity *models.Task) {
	// Add your custom logic here
}

// BeforeTaskPatch intercepts before a Task is partially updated (PATCH).
func BeforeTaskPatch(c *gin.Context, id string, updates map[string]interface{}) error {
	// Add your custom logic here
	return nil
}

// AfterTaskPatch intercepts after a Task is successfully patched.
func AfterTaskPatch(c *gin.Context, id string) {
	// Add your custom logic here
}

// BeforeTaskDelete intercepts before a Task is deleted.
func BeforeTaskDelete(c *gin.Context, id string) error {
	// Add your custom logic here
	return nil
}

// AfterTaskDelete intercepts after a Task is successfully deleted.
func AfterTaskDelete(c *gin.Context, id string) {
	// Add your custom logic here
}
