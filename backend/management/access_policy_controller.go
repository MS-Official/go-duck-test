package management

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"

	"go-duck-hybrid-test/middleware"
	"go-duck-hybrid-test/models"
)

// AccessPolicyRequest is the payload accepted when creating or updating a rule.
type AccessPolicyRequest struct {
	Endpoint    string `json:"endpoint" binding:"required"`
	Method      string `json:"method"`
	RealmRole   string `json:"realmRole"`
	UserID      string `json:"userId"`
	Effect      string `json:"effect" binding:"required"`
	Priority    int    `json:"priority"`
	Description string `json:"description"`
	IsActive    *bool  `json:"isActive"`
}

func normalizePolicyRequest(req *AccessPolicyRequest) error {
	req.Endpoint = strings.TrimSpace(req.Endpoint)
	if req.Endpoint == "" {
		return errInvalid("endpoint is required")
	}

	req.Method = strings.ToUpper(strings.TrimSpace(req.Method))
	if req.Method == "" {
		req.Method = "*"
	}

	req.RealmRole = strings.TrimSpace(req.RealmRole)
	if req.RealmRole == "" {
		req.RealmRole = "*"
	}

	req.Effect = strings.ToUpper(strings.TrimSpace(req.Effect))
	if req.Effect != string(models.PolicyEffectAllow) && req.Effect != string(models.PolicyEffectDeny) {
		return errInvalid("effect must be ALLOW or DENY")
	}

	return nil
}

type validationError struct{ msg string }

func (e validationError) Error() string { return e.msg }

func errInvalid(msg string) error { return validationError{msg: msg} }

// ListAccessPolicies returns every rule, newest first.
// GET /management/access-policy
func ListAccessPolicies(masterDB *gorm.DB) gin.HandlerFunc {
	return func(c *gin.Context) {
		var policies []models.AccessPolicy
		query := masterDB.Order("priority DESC, id DESC")

		if endpoint := c.Query("endpoint"); endpoint != "" {
			query = query.Where("endpoint = ?", endpoint)
		}
		if role := c.Query("realmRole"); role != "" {
			query = query.Where("realm_role = ?", role)
		}
		if active := c.Query("isActive"); active != "" {
			query = query.Where("is_active = ?", active == "true")
		}

		if err := query.Find(&policies).Error; err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}

		c.JSON(http.StatusOK, gin.H{"total": len(policies), "policies": policies})
	}
}

// CreateAccessPolicy adds a rule.
// POST /management/access-policy
func CreateAccessPolicy(masterDB *gorm.DB) gin.HandlerFunc {
	return func(c *gin.Context) {
		var req AccessPolicyRequest
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		if err := normalizePolicyRequest(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}

		isActive := true
		if req.IsActive != nil {
			isActive = *req.IsActive
		}

		policy := models.AccessPolicy{
			Endpoint:    req.Endpoint,
			Method:      req.Method,
			RealmRole:   req.RealmRole,
			UserID:      req.UserID,
			Effect:      models.PolicyEffect(req.Effect),
			Priority:    req.Priority,
			Description: req.Description,
			IsActive:    isActive,
		}

		if err := masterDB.Create(&policy).Error; err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}

		middleware.InvalidateAccessPolicyCache()
		c.JSON(http.StatusCreated, policy)
	}
}

// UpdateAccessPolicy replaces an existing rule.
// PUT /management/access-policy/:id
func UpdateAccessPolicy(masterDB *gorm.DB) gin.HandlerFunc {
	return func(c *gin.Context) {
		id, err := strconv.ParseUint(c.Param("id"), 10, 64)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid policy id"})
			return
		}

		var policy models.AccessPolicy
		if err := masterDB.First(&policy, id).Error; err != nil {
			c.JSON(http.StatusNotFound, gin.H{"error": "Policy not found"})
			return
		}

		var req AccessPolicyRequest
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		if err := normalizePolicyRequest(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}

		policy.Endpoint = req.Endpoint
		policy.Method = req.Method
		policy.RealmRole = req.RealmRole
		policy.UserID = req.UserID
		policy.Effect = models.PolicyEffect(req.Effect)
		policy.Priority = req.Priority
		policy.Description = req.Description
		if req.IsActive != nil {
			policy.IsActive = *req.IsActive
		}

		if err := masterDB.Save(&policy).Error; err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}

		middleware.InvalidateAccessPolicyCache()
		c.JSON(http.StatusOK, policy)
	}
}

// ToggleAccessPolicy flips is_active without touching the rest of the rule.
// PATCH /management/access-policy/:id/toggle
func ToggleAccessPolicy(masterDB *gorm.DB) gin.HandlerFunc {
	return func(c *gin.Context) {
		id, err := strconv.ParseUint(c.Param("id"), 10, 64)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid policy id"})
			return
		}

		var policy models.AccessPolicy
		if err := masterDB.First(&policy, id).Error; err != nil {
			c.JSON(http.StatusNotFound, gin.H{"error": "Policy not found"})
			return
		}

		policy.IsActive = !policy.IsActive
		if err := masterDB.Save(&policy).Error; err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}

		middleware.InvalidateAccessPolicyCache()
		c.JSON(http.StatusOK, policy)
	}
}

// DeleteAccessPolicy removes a rule.
// DELETE /management/access-policy/:id
func DeleteAccessPolicy(masterDB *gorm.DB) gin.HandlerFunc {
	return func(c *gin.Context) {
		id, err := strconv.ParseUint(c.Param("id"), 10, 64)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid policy id"})
			return
		}

		if err := masterDB.Delete(&models.AccessPolicy{}, id).Error; err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}

		middleware.InvalidateAccessPolicyCache()
		c.JSON(http.StatusOK, gin.H{"status": "deleted", "id": id})
	}
}

// SimulateAccessPolicy answers "what would happen for this request?" without
// making it. Precedence between overlapping wildcard and role rules is the part
// operators get wrong, so let them check a rule set before relying on it.
// POST /management/access-policy/simulate
func SimulateAccessPolicy(masterDB *gorm.DB) gin.HandlerFunc {
	return func(c *gin.Context) {
		var req struct {
			Endpoint string   `json:"endpoint" binding:"required"`
			Method   string   `json:"method"`
			UserID   string   `json:"userId"`
			Roles    []string `json:"roles"`
		}
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		if req.Method == "" {
			req.Method = "GET"
		}

		var policies []models.AccessPolicy
		if err := masterDB.Where("is_active = ?", true).Find(&policies).Error; err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}

		decision := middleware.EvaluateAccessPolicy(policies, req.Endpoint, strings.ToUpper(req.Method), req.UserID, req.Roles)

		response := gin.H{
			"allowed": decision.Allowed,
			"matched": decision.Matched,
		}
		if decision.Rule != nil {
			response["decidedBy"] = decision.Rule
		} else {
			response["reason"] = "no rule matched; default is allow"
		}

		c.JSON(http.StatusOK, response)
	}
}
