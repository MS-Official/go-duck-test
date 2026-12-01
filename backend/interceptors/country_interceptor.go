// @go-duck-preserve
// You can modify this file to intercept CRUD operations for Country.
// This file will not be overwritten by subsequent CLI generations unless you use the --reset flag.

package interceptors

import (
	"go-duck-hybrid-test/models"
	"github.com/gin-gonic/gin"
)

// BeforeCountryCreate intercepts before a new Country is inserted into the database.
// Returning an error will abort the operation and return a 400 Bad Request to the client.
func BeforeCountryCreate(c *gin.Context, entity *models.Country) error {
	// Add your custom logic here
	return nil
}

// AfterCountryCreate intercepts after a new Country is successfully inserted.
func AfterCountryCreate(c *gin.Context, entity *models.Country) {
	// Add your custom logic here
}

// BeforeCountryUpdate intercepts before a Country is fully updated (PUT).
func BeforeCountryUpdate(c *gin.Context, entity *models.Country) error {
	// Add your custom logic here
	return nil
}

// AfterCountryUpdate intercepts after a Country is successfully updated.
func AfterCountryUpdate(c *gin.Context, entity *models.Country) {
	// Add your custom logic here
}

// BeforeCountryPatch intercepts before a Country is partially updated (PATCH).
func BeforeCountryPatch(c *gin.Context, id string, updates map[string]interface{}) error {
	// Add your custom logic here
	return nil
}

// AfterCountryPatch intercepts after a Country is successfully patched.
func AfterCountryPatch(c *gin.Context, id string) {
	// Add your custom logic here
}

// BeforeCountryDelete intercepts before a Country is deleted.
func BeforeCountryDelete(c *gin.Context, id string) error {
	// Add your custom logic here
	return nil
}

// AfterCountryDelete intercepts after a Country is successfully deleted.
func AfterCountryDelete(c *gin.Context, id string) {
	// Add your custom logic here
}
