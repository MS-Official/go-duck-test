// @go-duck-preserve
// You can modify this file to intercept CRUD operations for Department.
// This file will not be overwritten by subsequent CLI generations unless you use the --reset flag.

package interceptors

import (
	"go-duck-hybrid-test/models"
	"github.com/gin-gonic/gin"
)

// BeforeDepartmentCreate intercepts before a new Department is inserted into the database.
// Returning an error will abort the operation and return a 400 Bad Request to the client.
func BeforeDepartmentCreate(c *gin.Context, entity *models.Department) error {
	// Add your custom logic here
	return nil
}

// AfterDepartmentCreate intercepts after a new Department is successfully inserted.
func AfterDepartmentCreate(c *gin.Context, entity *models.Department) {
	// Add your custom logic here
}

// BeforeDepartmentUpdate intercepts before a Department is fully updated (PUT).
func BeforeDepartmentUpdate(c *gin.Context, entity *models.Department) error {
	// Add your custom logic here
	return nil
}

// AfterDepartmentUpdate intercepts after a Department is successfully updated.
func AfterDepartmentUpdate(c *gin.Context, entity *models.Department) {
	// Add your custom logic here
}

// BeforeDepartmentPatch intercepts before a Department is partially updated (PATCH).
func BeforeDepartmentPatch(c *gin.Context, id string, updates map[string]interface{}) error {
	// Add your custom logic here
	return nil
}

// AfterDepartmentPatch intercepts after a Department is successfully patched.
func AfterDepartmentPatch(c *gin.Context, id string) {
	// Add your custom logic here
}

// BeforeDepartmentDelete intercepts before a Department is deleted.
func BeforeDepartmentDelete(c *gin.Context, id string) error {
	// Add your custom logic here
	return nil
}

// AfterDepartmentDelete intercepts after a Department is successfully deleted.
func AfterDepartmentDelete(c *gin.Context, id string) {
	// Add your custom logic here
}
