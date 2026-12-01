
package middleware

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"time"
	"go-duck-hybrid-test/cache"
	"go-duck-hybrid-test/config"

	"github.com/gin-gonic/gin"
	"golang.org/x/time/rate"
)

var (
	limiters = make(map[string]*rate.Limiter)
	mu       sync.Mutex
	ctx      = context.Background()
)

// RateLimitMiddleware provides distributed burst protection using Redis (Zero-Trust fallback to local)
func RateLimitMiddleware(cfg *config.Config) gin.HandlerFunc {
	return func(c *gin.Context) {
		rps := cfg.GoDuck.Security.RateLimit.RPS
		burst := cfg.GoDuck.Security.RateLimit.Burst

		// Try to identify by User (KeycloakID) instead of IP for Zero-Trust accuracy
		identifier := c.ClientIP()
		if uid, exists := c.Get("KeycloakID"); exists {
			identifier = uid.(string)
		}

		// 1. Distributed Redis Architecture (Enterprise Grade)
		if cache.RedisClient != nil {
			// Fixed Window Counter per second
			key := fmt.Sprintf("rate_limit:%s:%d", identifier, time.Now().Unix())
			count, err := cache.RedisClient.Incr(ctx, key).Result()
			
			if err == nil {
				if count == 1 {
					cache.RedisClient.Expire(ctx, key, 2*time.Second) // Small TTL for Sliding RPS
				}
				if count > int64(rps)+int64(burst) { // Allow burst
					c.AbortWithStatusJSON(http.StatusTooManyRequests, gin.H{
						"error": "Distributed Rate limit exceeded. Please try again later.",
					})
					return
				}
				c.Next()
				return
			}
			// If Redis fails, gracefully degrade to fallback
		}

		// 2. Local Fallback Architecture
		mu.Lock()
		limiter, exists := limiters[identifier]
		if !exists {
			limiter = rate.NewLimiter(rate.Limit(rps), burst)
			limiters[identifier] = limiter
		}
		mu.Unlock()

		if !limiter.Allow() {
			c.AbortWithStatusJSON(http.StatusTooManyRequests, gin.H{
				"error": "Internal Rate limit exceeded. Please try again later.",
			})
			return
		}
		c.Next()
	}
}
