package middleware

import (
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"
	"gorm.io/gorm"

	"go-duck-hybrid-test/config"
	"go-duck-hybrid-test/logger"
	"go-duck-hybrid-test/models"
)

// accessPolicyCacheDefaultTTL is the floor used when the configured TTL
// (go-duck.security.access-policy.cache-ttl) is zero, negative, or unset --
// caching must never silently turn itself off and start hammering the
// database on every single request just because a config value is missing.
const accessPolicyCacheDefaultTTL = 30 * time.Second

type accessPolicyCache struct {
	mu       sync.RWMutex
	policies []models.AccessPolicy
	loadedAt time.Time
	loaded   bool
}

var accessPolicyStore = &accessPolicyCache{}

// InvalidateAccessPolicyCache forces the next request to reload rules from the
// database. Called by the management API after any write.
func InvalidateAccessPolicyCache() {
	accessPolicyStore.mu.Lock()
	accessPolicyStore.loaded = false
	accessPolicyStore.mu.Unlock()
}

// snapshot returns the cached rule set, reloading it from the database once it is
// older than ttl. Rules change rarely and this runs on every request, so they are
// cached rather than read per call. ttl is operator-tunable via
// go-duck.security.access-policy.cache-ttl: a change made through the management
// API is visible immediately on the pod that served the write (it invalidates
// directly) and within one ttl everywhere else.
func (p *accessPolicyCache) snapshot(db *gorm.DB, ttl time.Duration) []models.AccessPolicy {
	if ttl <= 0 {
		ttl = accessPolicyCacheDefaultTTL
	}

	p.mu.RLock()
	if p.loaded && time.Since(p.loadedAt) < ttl {
		cached := p.policies
		p.mu.RUnlock()
		return cached
	}
	p.mu.RUnlock()

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.loaded && time.Since(p.loadedAt) < ttl {
		return p.policies
	}

	var rows []models.AccessPolicy
	if err := db.Where("is_active = ?", true).Find(&rows).Error; err != nil {
		// Serve the previous snapshot rather than failing open on a fresh set.
		// A transient database blip must not silently drop every DENY rule.
		logger.Error("AccessPolicy: could not reload rules, reusing last known set: %v", err)
		return p.policies
	}

	p.policies = rows
	p.loadedAt = time.Now()
	p.loaded = true
	return p.policies
}

// PolicyDecision is the result of evaluating a request against the rule set.
type PolicyDecision struct {
	Allowed bool
	Matched bool
	Rule    *models.AccessPolicy
}

// endpointMatches supports an exact path, a "/prefix/*" subtree, or a bare "*".
func endpointMatches(pattern string, path string) bool {
	pattern = strings.TrimSpace(pattern)
	if pattern == "*" || pattern == "/*" {
		return true
	}
	if strings.HasSuffix(pattern, "/*") {
		prefix := strings.TrimSuffix(pattern, "/*")
		return strings.EqualFold(path, prefix) || strings.HasPrefix(strings.ToLower(path), strings.ToLower(prefix)+"/")
	}
	if strings.HasSuffix(pattern, "*") {
		return strings.HasPrefix(strings.ToLower(path), strings.ToLower(strings.TrimSuffix(pattern, "*")))
	}
	return strings.EqualFold(pattern, path)
}

func hasRole(roles []string, want string) bool {
	for _, r := range roles {
		if strings.EqualFold(strings.TrimSpace(r), strings.TrimSpace(want)) {
			return true
		}
	}
	return false
}

// EvaluateAccessPolicy resolves a request against the rule set.
//
// Precedence is by SPECIFICITY, not by declaration order and not "deny always
// wins". That is what makes the intended pattern work:
//
//	DENY  /api/system/metrics GET *                 <- blanket block
//	ALLOW /api/system/metrics GET ROLE_REALM_ADMIN   <- carve-out
//
// The admin matches both rules; the role-specific one is more specific, so it
// wins and access is granted. Everyone else matches only the wildcard and is
// denied. Under a "deny overrides" model the carve-out could never work.
//
// Score, most significant first:
//
//	user-specific rule  +8   (pinned to one Keycloak subject)
//	named realm role    +4   (beats "*")
//	exact endpoint      +2   (beats a wildcard path)
//	named method        +1   (beats "*")
//
// Priority is added on top (x100) as a manual override for genuine ties.
// If two rules still tie exactly, DENY wins -- the safe direction.
//
// Naming an endpoint in any ALLOW rule turns it into a whitelist: callers who
// match no rule are then denied. So restricting a route to one role takes a
// single rule, with no companion DENY:
//
//	ALLOW /api/reports GET ROLE_FINANCE     -> only ROLE_FINANCE gets in
//
// The wildcard-DENY-plus-carve-out form still behaves identically, and a lone
// DENY still works as a pure blacklist.
//
// An endpoint mentioned by NO rule is ALLOWED. That default is deliberate: it
// keeps the engine purely additive, so enabling it on an existing deployment
// changes nothing until an operator writes a rule.
func EvaluateAccessPolicy(policies []models.AccessPolicy, path string, method string, userID string, roles []string) PolicyDecision {
	bestScore := -1
	denyWins := false
	var best *models.AccessPolicy

	// Set once this endpoint+method is named by ANY active ALLOW rule, whether or
	// not the caller matches it. See the implicit-deny note at the bottom.
	restricted := false

	for i := range policies {
		policy := policies[i]

		if !policy.IsActive {
			continue
		}
		if !endpointMatches(policy.Endpoint, path) {
			continue
		}
		if policy.Method != "*" && !strings.EqualFold(policy.Method, method) {
			continue
		}

		// Deliberately recorded BEFORE the subject checks below: the question is
		// "is this resource restricted at all", which is independent of who is
		// asking.
		if policy.Effect == models.PolicyEffectAllow {
			restricted = true
		}

		score := 0
		if policy.UserID != "" {
			if userID == "" || !strings.EqualFold(policy.UserID, userID) {
				continue
			}
			score += 8
		}
		if policy.RealmRole != "*" {
			if !hasRole(roles, policy.RealmRole) {
				continue
			}
			score += 4
		}
		if !strings.Contains(policy.Endpoint, "*") {
			score += 2
		}
		if policy.Method != "*" {
			score++
		}
		score += policy.Priority * 100

		isDeny := policy.Effect == models.PolicyEffectDeny

		if score > bestScore {
			bestScore = score
			denyWins = isDeny
			best = &policies[i]
		} else if score == bestScore && isDeny && !denyWins {
			// Exact tie between an ALLOW and a DENY: fail safe.
			denyWins = true
			best = &policies[i]
		}
	}

	if bestScore < 0 {
		// Nothing matched this caller. Two very different situations:
		//
		//  1. Some ALLOW rule names this endpoint+method, but not for them --
		//     the resource is a whitelist and they are not on it. DENY.
		//  2. No rule mentions this endpoint at all -- the engine has no opinion.
		//     ALLOW, so the rule set stays purely additive.
		//
		// Case 1 is what lets a single rule express "restrict this to one role":
		//
		//     ALLOW /api/reports GET ROLE_FINANCE
		//
		// with no companion DENY. Without it that rule would be a no-op, since
		// everyone else would fall through to the default.
		if restricted {
			return PolicyDecision{Allowed: false, Matched: false}
		}
		return PolicyDecision{Allowed: true, Matched: false}
	}
	return PolicyDecision{Allowed: !denyWins, Matched: true, Rule: best}
}

// resolvePolicyIdentity determines who is making the request.
//
// The policy layer is registered globally so it can also govern root-level
// public routes (for example /api/system/metrics), which run before any group
// JWT middleware. Where identity has already been established it is reused;
// otherwise the bearer token is validated here with the same JWKS key lookup.
//
// An unverified token yields an anonymous identity. Authorization decisions are
// never made from unvalidated claims -- otherwise a forged role could satisfy an
// ALLOW carve-out and override a DENY.
func resolvePolicyIdentity(c *gin.Context, cfg *config.Config) (string, []string) {
	var userID string
	var roles []string

	if v, ok := c.Get("KeycloakID"); ok && v != nil {
		userID = fmt.Sprintf("%v", v)
	}
	if v, ok := c.Get("UserRoles"); ok {
		if list, ok := v.([]interface{}); ok {
			for _, r := range list {
				roles = append(roles, fmt.Sprintf("%v", r))
			}
			return userID, roles
		}
	}

	var tokenString string
	parts := strings.Split(c.GetHeader("Authorization"), " ")
	if len(parts) == 2 && strings.EqualFold(parts[0], "Bearer") {
		tokenString = parts[1]
	} else if qToken := c.Query("token"); qToken != "" {
		tokenString = qToken
	}

	if tokenString == "" {
		return userID, roles
	}

	token, err := jwt.Parse(tokenString, func(t *jwt.Token) (interface{}, error) {
		if _, ok := t.Method.(*jwt.SigningMethodRSA); !ok {
			return nil, fmt.Errorf("unexpected signing method: %v", t.Header["alg"])
		}
		kid, ok := t.Header["kid"].(string)
		if !ok {
			return nil, fmt.Errorf("missing kid header")
		}
		return GetPublicKeyByKid(kid, cfg)
	}, jwt.WithLeeway(10*time.Second))

	if err != nil || !token.Valid {
		return userID, roles
	}

	claims, ok := token.Claims.(jwt.MapClaims)
	if !ok {
		return userID, roles
	}
	if sub, ok := claims["sub"].(string); ok {
		userID = sub
	}
	if realmAccess, ok := claims["realm_access"].(map[string]interface{}); ok {
		if list, ok := realmAccess["roles"].([]interface{}); ok {
			for _, r := range list {
				roles = append(roles, fmt.Sprintf("%v", r))
			}
		}
	}
	if resourceAccess, ok := claims["resource_access"].(map[string]interface{}); ok {
		for _, client := range resourceAccess {
			if clientMap, ok := client.(map[string]interface{}); ok {
				if list, ok := clientMap["roles"].([]interface{}); ok {
					for _, r := range list {
						roles = append(roles, fmt.Sprintf("%v", r))
					}
				}
			}
		}
	}

	return userID, roles
}

// AccessPolicyMiddleware enforces the AccessPolicy rule set.
//
// Register it globally, before route groups, so a single decision point covers
// both public root routes and authenticated API groups.
func AccessPolicyMiddleware(db *gorm.DB, cfg *config.Config) gin.HandlerFunc {
	return func(c *gin.Context) {
		if db == nil {
			c.Next()
			return
		}

		policies := accessPolicyStore.snapshot(db, cfg.GoDuck.Security.AccessPolicy.CacheTTL)
		if len(policies) == 0 {
			c.Next()
			return
		}

		userID, roles := resolvePolicyIdentity(c, cfg)
		decision := EvaluateAccessPolicy(policies, c.Request.URL.Path, c.Request.Method, userID, roles)

		if !decision.Allowed {
			reason := "endpoint is restricted and no ALLOW rule matched this caller"
			if decision.Rule != nil {
				reason = fmt.Sprintf("denied by rule #%d (%s %s role=%s)",
					decision.Rule.ID, decision.Rule.Method, decision.Rule.Endpoint, decision.Rule.RealmRole)
			}
			logger.Warn("AccessPolicy DENY %s %s: %s", c.Request.Method, c.Request.URL.Path, reason)
			c.AbortWithStatusJSON(http.StatusForbidden, gin.H{
				"error":  "Access denied by policy",
				"reason": reason,
				"path":   c.Request.URL.Path,
				"method": c.Request.Method,
			})
			return
		}

		c.Next()
	}
}
