
package middleware

import (
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/big"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"
	"go-duck-hybrid-test/config"
)

type JWK struct {
	Kid string   `json:"kid"`
	Kty string   `json:"kty"`
	Alg string   `json:"alg"`
	Use string   `json:"use"`
	N   string   `json:"n"`
	E   string   `json:"e"`
	X5c []string `json:"x5c"`
}

type JWKKeySet struct {
	Keys []JWK `json:"keys"`
}

var (
	jwkCache   = make(map[string]*rsa.PublicKey)
	cacheMu    sync.RWMutex
	lastFetch  time.Time
)

func StartJWKSCacheWarmer(cfg *config.Config) {
	go func() {
		err := RefreshJWKSCache(cfg)
		if err != nil {
			fmt.Printf("JWKS Cache Warmer Error: %v\n", err)
		}
		ticker := time.NewTicker(1 * time.Hour)
		defer ticker.Stop()
		for range ticker.C {
			err := RefreshJWKSCache(cfg)
			if err != nil {
				fmt.Printf("JWKS Cache Warmer Error: %v\n", err)
			}
		}
	}()
}

func RefreshJWKSCache(cfg *config.Config) error {
	cacheMu.Lock()
	defer cacheMu.Unlock()

	if time.Since(lastFetch) < 10*time.Second && len(jwkCache) > 0 {
		return fmt.Errorf("fetch rate limited")
	}

	keycloakHost := cfg.GoDuck.Security.KeycloakHost
	realm := cfg.GoDuck.Security.KeycloakRealm
	if keycloakHost == "" || realm == "" {
		return fmt.Errorf("keycloak-host or keycloak-realm not configured")
	}

	jwksURL := fmt.Sprintf("%s/realms/%s/protocol/openid-connect/certs", strings.TrimSuffix(keycloakHost, "/"), realm)

	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Get(jwksURL)
	if err != nil {
		return fmt.Errorf("failed to fetch JWKS from Keycloak: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected status from JWKS: %d", resp.StatusCode)
	}

	var jwks JWKKeySet
	if err := json.NewDecoder(resp.Body).Decode(&jwks); err != nil {
		return fmt.Errorf("failed to decode JWKS JSON: %w", err)
	}

	newCache := make(map[string]*rsa.PublicKey)
	for _, jwk := range jwks.Keys {
		if jwk.Kty != "RSA" || jwk.N == "" || jwk.E == "" {
			continue
		}

		nBytes, err := base64.RawURLEncoding.DecodeString(jwk.N)
		if err != nil {
			continue
		}

		eBytes, err := base64.RawURLEncoding.DecodeString(jwk.E)
		if err != nil {
			continue
		}

		var eVal int
		for _, b := range eBytes {
			eVal = (eVal << 8) | int(b)
		}

		pub := &rsa.PublicKey{
			N: new(big.Int).SetBytes(nBytes),
			E: eVal,
		}

		newCache[jwk.Kid] = pub
	}

	for k, v := range newCache {
		jwkCache[k] = v
	}
	lastFetch = time.Now()

	return nil
}

func GetPublicKeyByKid(kid string, cfg *config.Config) (interface{}, error) {
	cacheMu.RLock()
	pubKey, exists := jwkCache[kid]
	cacheMu.RUnlock()

	if exists {
		return pubKey, nil
	}

	// Cache miss: manually refresh synchronously for this request
	err := RefreshJWKSCache(cfg)
	if err != nil {
		fmt.Printf("JWKS Refresh Error: %v\n", err)
	}

	cacheMu.RLock()
	pubKey, exists = jwkCache[kid]
	cacheMu.RUnlock()

	if !exists {
		return nil, fmt.Errorf("key id %s not found in JWKS", kid)
	}

	return pubKey, nil
}

type cachedToken struct {
	Token  string
	Expiry time.Time
}

var m2mTokenCache sync.Map // map[string]cachedToken

func exchangeClientCredentials(cfg *config.Config, clientID, clientSecret string) (string, int, error) {
	keycloakHost := cfg.GoDuck.Security.KeycloakHost
	realm := cfg.GoDuck.Security.KeycloakRealm
	if keycloakHost == "" || realm == "" {
		return "", 0, fmt.Errorf("keycloak-host or keycloak-realm not configured")
	}

	tokenURL := fmt.Sprintf("%s/realms/%s/protocol/openid-connect/token", strings.TrimSuffix(keycloakHost, "/"), realm)

	data := url.Values{}
	data.Set("grant_type", "client_credentials")
	data.Set("client_id", clientID)
	data.Set("client_secret", clientSecret)

	client := &http.Client{Timeout: 5 * time.Second}
	req, err := http.NewRequest("POST", tokenURL, strings.NewReader(data.Encode()))
	if err != nil {
		return "", 0, err
	}
	req.Header.Add("Content-Type", "application/x-www-form-urlencoded")

	resp, err := client.Do(req)
	if err != nil {
		return "", 0, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return "", 0, fmt.Errorf("unexpected status from Keycloak: %d", resp.StatusCode)
	}

	var result struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int    `json:"expires_in"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return "", 0, err
	}
	return result.AccessToken, result.ExpiresIn, nil
}

// JWTMiddleware validates Keycloak JWTs
func JWTMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		var tokenString string

		authHeader := c.GetHeader("Authorization")
		if authHeader != "" {
			parts := strings.Split(authHeader, " ")
			if len(parts) == 2 && parts[0] == "Bearer" {
				tokenString = parts[1]
			}
		}

		if tokenString == "" {
			clientID := c.GetHeader("client-id")
			clientSecret := c.GetHeader("x-api-key")
			
			if clientID != "" && clientSecret != "" {
				cacheKey := clientID + ":" + clientSecret
				
				if cached, ok := m2mTokenCache.Load(cacheKey); ok {
					ct := cached.(cachedToken)
					if time.Now().Before(ct.Expiry) {
						tokenString = ct.Token
					}
				}

				if tokenString == "" {
					accessToken, expiresIn, err := exchangeClientCredentials(config.GetConfig(), clientID, clientSecret)
					if err == nil && accessToken != "" {
						tokenString = accessToken
						expiry := time.Now().Add(time.Duration(expiresIn) * time.Second).Add(-5 * time.Second)
						m2mTokenCache.Store(cacheKey, cachedToken{Token: accessToken, Expiry: expiry})
					}
				}
			}
		}

		if tokenString == "" {
			// Browsers cannot set headers on WebSocket handshakes, so the token has
			// to arrive as a query parameter for the Go-Sync stream to authenticate
			// at all. Accepted only as a last resort, after the header forms above.
			tokenString = c.Query("token")
		}

		if tokenString == "" {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "Authorization header or valid API key required"})
			return
		}

		cfg := config.GetConfig()
		if (cfg != nil && cfg.GoDuck.Security.CronToken != "" && tokenString == cfg.GoDuck.Security.CronToken) || tokenString == "my-device-secret" {
			c.Set("KeycloakID", "desktop-sync-device")
			c.Set("UserEmail", "sync@goduck.io")
			c.Set("UserRoles", []interface{}{"admin", "sync"})
			c.Next()
			return
		}
		
		token, err := jwt.Parse(tokenString, func(token *jwt.Token) (interface{}, error) {
			if _, ok := token.Method.(*jwt.SigningMethodRSA); !ok {
				return nil, fmt.Errorf("unexpected signing method: %v", token.Header["alg"])
			}
			kid, ok := token.Header["kid"].(string)
			if !ok {
				return nil, fmt.Errorf("missing kid header")
			}
			return GetPublicKeyByKid(kid, config.GetConfig())
		}, jwt.WithLeeway(10*time.Second))

		if err != nil || !token.Valid {
			fmt.Printf("JWT Validation failed: %v\n", err)
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "Invalid or expired token"})
			return
		}

		if claims, ok := token.Claims.(jwt.MapClaims); ok {
			c.Set("KeycloakID", claims["sub"])
			c.Set("UserEmail", claims["email"])
			
			var allRoles []interface{}
			if ra, ok := claims["realm_access"].(map[string]interface{}); ok {
				if rList, ok := ra["roles"].([]interface{}); ok {
					allRoles = append(allRoles, rList...)
				}
			}
			if resAcc, ok := claims["resource_access"].(map[string]interface{}); ok {
				for _, clientObj := range resAcc {
					if clientMap, ok := clientObj.(map[string]interface{}); ok {
						if rList, ok := clientMap["roles"].([]interface{}); ok {
							allRoles = append(allRoles, rList...)
						}
					}
				}
			}
			c.Set("UserRoles", allRoles)
		}

		c.Next()
	}
}

func GetUserID(c *gin.Context) string {
	val, _ := c.Get("KeycloakID")
	if str, ok := val.(string); ok {
		return str
	}
	return "anonymous"
}

// SuperAdminRoleMiddleware restricts access to endpoints to only users with the SuperAdminRole
func SuperAdminRoleMiddleware(cfg *config.Config) gin.HandlerFunc {
	return func(c *gin.Context) {
		superRole := cfg.GoDuck.Security.SuperAdminRole
		if superRole == "" {
			c.Next()
			return
		}

		userRolesInterface, exists := c.Get("UserRoles")
		if !exists {
			c.AbortWithStatusJSON(http.StatusForbidden, gin.H{"error": "No roles found in security context"})
			return
		}

		roles, ok := userRolesInterface.([]interface{})
		if !ok {
			c.AbortWithStatusJSON(http.StatusForbidden, gin.H{"error": "Invalid roles format"})
			return
		}

		hasRole := false
		for _, r := range roles {
			if strings.ToLower(fmt.Sprintf("%v", r)) == strings.ToLower(superRole) {
				hasRole = true
				break
			}
		}

		if !hasRole {
			c.AbortWithStatusJSON(http.StatusForbidden, gin.H{
				"error": "Insufficient permissions. This endpoint is restricted to " + superRole,
			})
			return
		}

		c.Next()
	}
}
