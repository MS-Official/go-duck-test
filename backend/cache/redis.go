
package cache

import (
	"context"
	"encoding/json"
	"log"
	"sync/atomic"
	"time"

	"go-duck-hybrid-test/config"
	"github.com/go-redis/redis/v8"
)

var (
	RedisClient *redis.Client
	ctx         = context.Background()
	CacheHits   uint64
	CacheMisses uint64
	KeyPrefix   string
)

// InitCache initializes Redis or Valkey if enabled
func InitCache(cfg *config.Config) {
	var enabled bool
	var host, username, password string
	var db int
	var cacheType string

	if cfg.GoDuck.Cache.Valkey.Enabled {
		enabled = true
		host = cfg.GoDuck.Cache.Valkey.Host
		username = cfg.GoDuck.Cache.Valkey.Username
		password = cfg.GoDuck.Cache.Valkey.Password
		db = cfg.GoDuck.Cache.Valkey.DB
		cacheType = "Valkey"
		KeyPrefix = cfg.GoDuck.Cache.Valkey.KeyPrefix
	} else if cfg.GoDuck.Cache.Redis.Enabled {
		enabled = true
		host = cfg.GoDuck.Cache.Redis.Host
		username = cfg.GoDuck.Cache.Redis.Username
		password = cfg.GoDuck.Cache.Redis.Password
		db = cfg.GoDuck.Cache.Redis.DB
		cacheType = "Redis"
		KeyPrefix = cfg.GoDuck.Cache.Redis.KeyPrefix
	}

	if !enabled {
		log.Println("Caching is disabled.")
		return
	}

	if KeyPrefix == "" {
		KeyPrefix = cfg.GoDuck.Name
	}

	client := redis.NewClient(&redis.Options{
		Addr:     host,
		Username: username,
		Password: password,
		DB:       db,
	})

	// Perform a quick ping to verify connection without crashing the app
	if err := client.Ping(ctx).Err(); err != nil {
		log.Printf("Warning: Cache (%s) is enabled but unreachable at %s: %v. Caching will be bypassed.", cacheType, host, err)
		return
	}

	RedisClient = client
	log.Printf("Connected to Cache (%s) at %s [Namespace: %s]", cacheType, host, KeyPrefix)
}

// Get retrieves a value from cache
func Get(key string, dest interface{}) bool {
	if RedisClient == nil {
		return false
	}

	prefixedKey := KeyPrefix + ":" + key
	val, err := RedisClient.Get(ctx, prefixedKey).Result()
	if err != nil {
		if err != redis.Nil {
			log.Printf("Redis Get Error: %v", err)
		}
		atomic.AddUint64(&CacheMisses, 1)
		return false
	}

	err = json.Unmarshal([]byte(val), dest)
	if err == nil {
		atomic.AddUint64(&CacheHits, 1)
	} else {
		atomic.AddUint64(&CacheMisses, 1)
	}
	return err == nil
}

// Set stores a value in cache with TTL
func Set(key string, value interface{}, ttl time.Duration) {
	if RedisClient == nil {
		return
	}

	prefixedKey := KeyPrefix + ":" + key
	data, err := json.Marshal(value)
	if err != nil {
		log.Printf("Redis Marshal Error: %v", err)
		return
	}

	if err := RedisClient.Set(ctx, prefixedKey, data, ttl).Err(); err != nil {
		log.Printf("Redis Set Error: %v", err)
	}
}

// Delete removes a key from cache
func Delete(key string) {
	if RedisClient == nil {
		return
	}
	prefixedKey := KeyPrefix + ":" + key
	RedisClient.Del(ctx, prefixedKey)
}

// ClearPattern deletes all keys matching a pattern (e.g. for entity invalidation)
func ClearPattern(pattern string) {
	if RedisClient == nil {
		return
	}
	prefixedPattern := KeyPrefix + ":" + pattern
	iter := RedisClient.Scan(ctx, 0, prefixedPattern, 0).Iterator()
	for iter.Next(ctx) {
		RedisClient.Del(ctx, iter.Val())
	}
}
