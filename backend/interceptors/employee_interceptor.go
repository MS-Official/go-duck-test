// @go-duck-preserve
// You can modify this file to intercept CRUD operations for Employee.
// This file will not be overwritten by subsequent CLI generations unless you use the --reset flag.

package interceptors

import (
	"go-duck-hybrid-test/models"
	"github.com/gin-gonic/gin"
)

// BeforeEmployeeCreate intercepts before a new Employee is inserted into the database.
// Returning an error will abort the operation and return a 400 Bad Request to the client.
func BeforeEmployeeCreate(c *gin.Context, entity *models.Employee) error {
	// Add your custom logic here
	return nil
}

// AfterEmployeeCreate intercepts after a new Employee is successfully inserted.
func AfterEmployeeCreate(c *gin.Context, entity *models.Employee) {
	// Add your custom logic here
}

// BeforeEmployeeUpdate intercepts before a Employee is fully updated (PUT).
func BeforeEmployeeUpdate(c *gin.Context, entity *models.Employee) error {
	// Add your custom logic here
	return nil
}

// AfterEmployeeUpdate intercepts after a Employee is successfully updated.
func AfterEmployeeUpdate(c *gin.Context, entity *models.Employee) {
	// Add your custom logic here
}

// BeforeEmployeePatch intercepts before a Employee is partially updated (PATCH).
func BeforeEmployeePatch(c *gin.Context, id string, updates map[string]interface{}) error {
	// Add your custom logic here
	return nil
}

// AfterEmployeePatch intercepts after a Employee is successfully patched.
func AfterEmployeePatch(c *gin.Context, id string) {
	// Add your custom logic here
}

// BeforeEmployeeDelete intercepts before a Employee is deleted.
func BeforeEmployeeDelete(c *gin.Context, id string) error {
	// Add your custom logic here
	return nil
}

// AfterEmployeeDelete intercepts after a Employee is successfully deleted.
func AfterEmployeeDelete(c *gin.Context, id string) {
	// Add your custom logic here
}
