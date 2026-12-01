package graph

import (
"net/http"
"go-duck-hybrid-test/models"

"github.com/gin-gonic/gin"
"gorm.io/gorm"
"fmt"
)

// Resolver for each entity (Federated)
func ResolveRegionFederated(silos map[string]*gorm.DB, id uint) ([]interface{}, error) {
	var results []interface{}
	for role, db := range silos {
		var e models.Region
		if err := db.First(&e, id).Error; err == nil {
			results = append(results, gin.H{
				"role": role,
				"data": e,
			})
		}
	}
	return results, nil
}

func ResolveAllRegionsFederated(silos map[string]*gorm.DB) ([]interface{}, error) {
	var results []interface{}
	for role, db := range silos {
		var list []models.Region
		if err := db.Find(&list).Error; err == nil {
			results = append(results, gin.H{
				"role":  role,
				"items": list,
			})
		}
	}
	return results, nil
}
func ResolveCountryFederated(silos map[string]*gorm.DB, id uint) ([]interface{}, error) {
	var results []interface{}
	for role, db := range silos {
		var e models.Country
		if err := db.First(&e, id).Error; err == nil {
			results = append(results, gin.H{
				"role": role,
				"data": e,
			})
		}
	}
	return results, nil
}

func ResolveAllCountrysFederated(silos map[string]*gorm.DB) ([]interface{}, error) {
	var results []interface{}
	for role, db := range silos {
		var list []models.Country
		if err := db.Find(&list).Error; err == nil {
			results = append(results, gin.H{
				"role":  role,
				"items": list,
			})
		}
	}
	return results, nil
}
func ResolveLocationFederated(silos map[string]*gorm.DB, id uint) ([]interface{}, error) {
	var results []interface{}
	for role, db := range silos {
		var e models.Location
		if err := db.First(&e, id).Error; err == nil {
			results = append(results, gin.H{
				"role": role,
				"data": e,
			})
		}
	}
	return results, nil
}

func ResolveAllLocationsFederated(silos map[string]*gorm.DB) ([]interface{}, error) {
	var results []interface{}
	for role, db := range silos {
		var list []models.Location
		if err := db.Find(&list).Error; err == nil {
			results = append(results, gin.H{
				"role":  role,
				"items": list,
			})
		}
	}
	return results, nil
}
func ResolveDepartmentFederated(silos map[string]*gorm.DB, id uint) ([]interface{}, error) {
	var results []interface{}
	for role, db := range silos {
		var e models.Department
		if err := db.First(&e, id).Error; err == nil {
			results = append(results, gin.H{
				"role": role,
				"data": e,
			})
		}
	}
	return results, nil
}

func ResolveAllDepartmentsFederated(silos map[string]*gorm.DB) ([]interface{}, error) {
	var results []interface{}
	for role, db := range silos {
		var list []models.Department
		if err := db.Find(&list).Error; err == nil {
			results = append(results, gin.H{
				"role":  role,
				"items": list,
			})
		}
	}
	return results, nil
}
func ResolveTaskFederated(silos map[string]*gorm.DB, id uint) ([]interface{}, error) {
	var results []interface{}
	for role, db := range silos {
		var e models.Task
		if err := db.First(&e, id).Error; err == nil {
			results = append(results, gin.H{
				"role": role,
				"data": e,
			})
		}
	}
	return results, nil
}

func ResolveAllTasksFederated(silos map[string]*gorm.DB) ([]interface{}, error) {
	var results []interface{}
	for role, db := range silos {
		var list []models.Task
		if err := db.Find(&list).Error; err == nil {
			results = append(results, gin.H{
				"role":  role,
				"items": list,
			})
		}
	}
	return results, nil
}
func ResolveEmployeeFederated(silos map[string]*gorm.DB, id uint) ([]interface{}, error) {
	var results []interface{}
	for role, db := range silos {
		var e models.Employee
		if err := db.First(&e, id).Error; err == nil {
			results = append(results, gin.H{
				"role": role,
				"data": e,
			})
		}
	}
	return results, nil
}

func ResolveAllEmployeesFederated(silos map[string]*gorm.DB) ([]interface{}, error) {
	var results []interface{}
	for role, db := range silos {
		var list []models.Employee
		if err := db.Find(&list).Error; err == nil {
			results = append(results, gin.H{
				"role":  role,
				"items": list,
			})
		}
	}
	return results, nil
}
func ResolveJobFederated(silos map[string]*gorm.DB, id uint) ([]interface{}, error) {
	var results []interface{}
	for role, db := range silos {
		var e models.Job
		if err := db.First(&e, id).Error; err == nil {
			results = append(results, gin.H{
				"role": role,
				"data": e,
			})
		}
	}
	return results, nil
}

func ResolveAllJobsFederated(silos map[string]*gorm.DB) ([]interface{}, error) {
	var results []interface{}
	for role, db := range silos {
		var list []models.Job
		if err := db.Find(&list).Error; err == nil {
			results = append(results, gin.H{
				"role":  role,
				"items": list,
			})
		}
	}
	return results, nil
}
func ResolveJobHistoryFederated(silos map[string]*gorm.DB, id uint) ([]interface{}, error) {
	var results []interface{}
	for role, db := range silos {
		var e models.JobHistory
		if err := db.First(&e, id).Error; err == nil {
			results = append(results, gin.H{
				"role": role,
				"data": e,
			})
		}
	}
	return results, nil
}

func ResolveAllJobHistorysFederated(silos map[string]*gorm.DB) ([]interface{}, error) {
	var results []interface{}
	for role, db := range silos {
		var list []models.JobHistory
		if err := db.Find(&list).Error; err == nil {
			results = append(results, gin.H{
				"role":  role,
				"items": list,
			})
		}
	}
	return results, nil
}

// HandleGraphQLRequest is the main bridge for the Federated Gin context
func HandleGraphQLRequest(c *gin.Context) {
	siloConns, exists := c.Get("tenantSiloConns")
	if !exists {
		c.JSON(http.StatusForbidden, gin.H{"error": "No tenant context found"})
		return
	}
	conns := siloConns.(map[string]*gorm.DB)

	var input struct {
		Query     string                 `json:"query"`
		Variables map[string]interface{} `json:"variables"`
	}

	if err := c.BindJSON(&input); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid GraphQL request"})
		return
	}

	// This is where real schema execution would happen using 'conns'
	// For POC, return successful federation state
	c.JSON(http.StatusOK, gin.H{
		"data": "Federated GraphQL Handler active with " + fmt.Sprintf("%d", len(conns)) + " silos.",
	})
}