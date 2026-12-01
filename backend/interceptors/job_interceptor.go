// @go-duck-preserve
// You can modify this file to intercept CRUD operations for Job.
// This file will not be overwritten by subsequent CLI generations unless you use the --reset flag.

package interceptors

import (
	"go-duck-hybrid-test/models"
	"github.com/gin-gonic/gin"
)

// BeforeJobCreate intercepts before a new Job is inserted into the database.
// Returning an error will abort the operation and return a 400 Bad Request to the client.
func BeforeJobCreate(c *gin.Context, entity *models.Job) error {
	// Add your custom logic here
	return nil
}

// AfterJobCreate intercepts after a new Job is successfully inserted.
func AfterJobCreate(c *gin.Context, entity *models.Job) {
	// Add your custom logic here
}

// BeforeJobUpdate intercepts before a Job is fully updated (PUT).
func BeforeJobUpdate(c *gin.Context, entity *models.Job) error {
	// Add your custom logic here
	return nil
}

// AfterJobUpdate intercepts after a Job is successfully updated.
func AfterJobUpdate(c *gin.Context, entity *models.Job) {
	// Add your custom logic here
}

// BeforeJobPatch intercepts before a Job is partially updated (PATCH).
func BeforeJobPatch(c *gin.Context, id string, updates map[string]interface{}) error {
	// Add your custom logic here
	return nil
}

// AfterJobPatch intercepts after a Job is successfully patched.
func AfterJobPatch(c *gin.Context, id string) {
	// Add your custom logic here
}

// BeforeJobDelete intercepts before a Job is deleted.
func BeforeJobDelete(c *gin.Context, id string) error {
	// Add your custom logic here
	return nil
}

// AfterJobDelete intercepts after a Job is successfully deleted.
func AfterJobDelete(c *gin.Context, id string) {
	// Add your custom logic here
}
