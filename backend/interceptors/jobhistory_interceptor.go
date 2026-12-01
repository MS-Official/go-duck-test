// @go-duck-preserve
// You can modify this file to intercept CRUD operations for JobHistory.
// This file will not be overwritten by subsequent CLI generations unless you use the --reset flag.

package interceptors

import (
	"go-duck-hybrid-test/models"
	"github.com/gin-gonic/gin"
)

// BeforeJobHistoryCreate intercepts before a new JobHistory is inserted into the database.
// Returning an error will abort the operation and return a 400 Bad Request to the client.
func BeforeJobHistoryCreate(c *gin.Context, entity *models.JobHistory) error {
	// Add your custom logic here
	return nil
}

// AfterJobHistoryCreate intercepts after a new JobHistory is successfully inserted.
func AfterJobHistoryCreate(c *gin.Context, entity *models.JobHistory) {
	// Add your custom logic here
}

// BeforeJobHistoryUpdate intercepts before a JobHistory is fully updated (PUT).
func BeforeJobHistoryUpdate(c *gin.Context, entity *models.JobHistory) error {
	// Add your custom logic here
	return nil
}

// AfterJobHistoryUpdate intercepts after a JobHistory is successfully updated.
func AfterJobHistoryUpdate(c *gin.Context, entity *models.JobHistory) {
	// Add your custom logic here
}

// BeforeJobHistoryPatch intercepts before a JobHistory is partially updated (PATCH).
func BeforeJobHistoryPatch(c *gin.Context, id string, updates map[string]interface{}) error {
	// Add your custom logic here
	return nil
}

// AfterJobHistoryPatch intercepts after a JobHistory is successfully patched.
func AfterJobHistoryPatch(c *gin.Context, id string) {
	// Add your custom logic here
}

// BeforeJobHistoryDelete intercepts before a JobHistory is deleted.
func BeforeJobHistoryDelete(c *gin.Context, id string) error {
	// Add your custom logic here
	return nil
}

// AfterJobHistoryDelete intercepts after a JobHistory is successfully deleted.
func AfterJobHistoryDelete(c *gin.Context, id string) {
	// Add your custom logic here
}
