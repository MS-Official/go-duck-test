
package middleware

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
    "log"
	"net/http"
	"strings"
	"sync"
    "sort"
	"time"

	"github.com/gin-gonic/gin"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"go-duck-hybrid-test/cache"
	"go-duck-hybrid-test/config"
	"go-duck-hybrid-test/models"
	"go-duck-hybrid-test/migrations"
)

// tenantConn is a lazily initialised silo connection.
//
// The sync.Once is the whole point: it serialises expensive setup (dialling the
// silo, applying migrations) per tenant, so a cold silo never blocks lookups for
// any other tenant. Concurrent callers for the same silo share one setup run
// rather than each starting their own.
type tenantConn struct {
	once sync.Once
	db   *gorm.DB
	err  error
}

// tenantMongoConn mirrors tenantConn for MongoDB silos.
type tenantMongoConn struct {
	once   sync.Once
	client *mongo.Client
	err    error
}

// TenantDBManager handles dynamic connection pooling for all tenants
type TenantDBManager struct {
	masterDB *gorm.DB
	configs  *config.Config

	// mu guards the conns map only, and is held for map access alone -- never
	// across a dial or a migration. mongoMu is separate so Mongo lookups do not
	// contend with Postgres lookups.
	mu         sync.RWMutex
	conns      map[string]*tenantConn
	mongoMu    sync.RWMutex
	mongoConns map[string]*tenantMongoConn
}

// siloMigrationTimeout bounds how long a cold-path request will wait for a silo
// to be brought up to schema before failing. Startup and provisioning normally
// migrate silos ahead of any request, so this ceiling should never be reached in
// practice -- it exists so a stuck migration surfaces as an error instead of
// hanging the request indefinitely.
const siloMigrationTimeout = 2 * time.Minute

var (
	manager *TenantDBManager
	once    sync.Once
)

func GetTenantManager(db *gorm.DB, cfg *config.Config) *TenantDBManager {
	once.Do(func() {
		manager = &TenantDBManager{
			masterDB:   db,
			configs:    cfg,
			conns:      make(map[string]*tenantConn),
			mongoConns: make(map[string]*tenantMongoConn),
		}
		if db != nil && cfg != nil && cfg.GoDuck.Datasource.Database != "" {
			manager.conns[cfg.GoDuck.Datasource.Database] = &tenantConn{db: db}
		}
	})
	return manager
}

// GetDB returns a pooled connection to a tenant silo, dialling and migrating it
// on first use.
//
// The global lock is held only long enough to look up or insert the map entry.
// Dialling and migrating happen outside it, under the entry's own sync.Once, so
// a cold silo can no longer stall requests for unrelated tenants.
func (m *TenantDBManager) GetDB(dbName string) (*gorm.DB, error) {
	if m.masterDB != nil && m.configs != nil && dbName == m.configs.GoDuck.Datasource.Database {
		return m.masterDB, nil
	}

	m.mu.RLock()
	entry, ok := m.conns[dbName]
	m.mu.RUnlock()

	if !ok {
		m.mu.Lock()
		// Double check: another goroutine may have inserted while we upgraded.
		if entry, ok = m.conns[dbName]; !ok {
			entry = &tenantConn{}
			m.conns[dbName] = entry
		}
		m.mu.Unlock()
	}

	entry.once.Do(func() {
		entry.db, entry.err = m.openSilo(dbName)
	})

	if entry.err != nil {
		// Fail closed. A silo whose schema could not be brought up to date must
		// not serve traffic, and must not stay cached as a poisoned entry --
		// drop it so the next request retries setup from scratch.
		m.mu.Lock()
		if current, ok := m.conns[dbName]; ok && current == entry {
			delete(m.conns, dbName)
		}
		m.mu.Unlock()
		return nil, entry.err
	}

	return entry.db, nil
}

// openSilo dials a tenant database and brings its schema up to date. It runs
// exactly once per silo per process, guarded by the caller's sync.Once.
func (m *TenantDBManager) openSilo(dbName string) (*gorm.DB, error) {
	ds := m.configs.GoDuck.Datasource
	sslMode := "disable"
	if ds.SSLMode != "" {
		sslMode = ds.SSLMode
	}
	dsn := fmt.Sprintf("host=%s user=%s password=%s dbname=%s port=%d sslmode=%s TimeZone=UTC",
		ds.Host, ds.Username, ds.Password, dbName, ds.Port, sslMode)
	if ds.PgBouncer {
		dsn += " statement_cache_mode=describe"
	}

	newDB, err := gorm.Open(postgres.Open(dsn), &gorm.Config{})
	if err != nil {
		return nil, fmt.Errorf("failed to connect to silo %s: %w", dbName, err)
	}

	sqlDB, err := newDB.DB()
	if err != nil {
		return nil, fmt.Errorf("failed to resolve pool for silo %s: %w", dbName, err)
	}

	maxOpen := m.configs.GoDuck.Multitenancy.MaxOpenConns
	if maxOpen == 0 {
		maxOpen = 5 // default fallback
	}
	maxIdle := m.configs.GoDuck.Multitenancy.MaxIdleConns
	if maxIdle == 0 {
		maxIdle = 2 // default fallback
	}
	sqlDB.SetMaxOpenConns(maxOpen)
	sqlDB.SetMaxIdleConns(maxIdle)
	sqlDB.SetConnMaxLifetime(m.configs.GoDuck.Datasource.ConnMaxLifetime)

	// Ensure Silo supports Distributed Outbox (Saga Consistency).
	//
	// Deliberately non-fatal. This DDL runs outside goose's advisory lock, so two
	// pods cold-opening the same silo can collide on a transient catalog error
	// ("tuple concurrently updated"). Treating that as fatal would take a healthy
	// silo out of service; the table is idempotent and the next attempt succeeds.
	if err := newDB.AutoMigrate(&models.DistributedOutbox{}); err != nil {
		log.Printf("Warning: could not prepare outbox table on silo %s: %v", dbName, err)
	}

	// Normally a no-op: silos are migrated at startup and at provisioning time.
	// This covers the gap where another pod provisioned this silo after we
	// booted. EnsureTenantSchema returns immediately when nothing is pending,
	// and takes a per-database advisory lock when work is required, so pods do
	// not race each other.
	ctx, cancel := context.WithTimeout(context.Background(), siloMigrationTimeout)
	defer cancel()
	if err := migrations.EnsureTenantSchema(ctx, newDB, dbName); err != nil {
		sqlDB.Close()
		return nil, fmt.Errorf("failed to migrate silo %s: %w", dbName, err)
	}

	return newDB, nil
}

func (m *TenantDBManager) GetMongoClient(dbName string) (*mongo.Client, error) {
	m.mongoMu.RLock()
	entry, ok := m.mongoConns[dbName]
	m.mongoMu.RUnlock()

	if !ok {
		m.mongoMu.Lock()
		if entry, ok = m.mongoConns[dbName]; !ok {
			entry = &tenantMongoConn{}
			m.mongoConns[dbName] = entry
		}
		m.mongoMu.Unlock()
	}

	entry.once.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		// For multi-tenancy in MongoDB, we either use one client and switch DBs,
		// or create a client per DB if they are on different hosts.
		// Here we assume same host, different DBs for performance.
		entry.client, entry.err = mongo.Connect(ctx, options.Client().ApplyURI(m.configs.GetMongoURI()))
	})

	if entry.err != nil {
		m.mongoMu.Lock()
		if current, ok := m.mongoConns[dbName]; ok && current == entry {
			delete(m.mongoConns, dbName)
		}
		m.mongoMu.Unlock()
		return nil, entry.err
	}

	return entry.client, nil
}

func GenerateCacheKey(prefix string, parts ...string) string {
    hasher := sha256.New()
    hasher.Write([]byte(strings.Join(parts, "|")))
    return prefix + ":" + hex.EncodeToString(hasher.Sum(nil))
}

func GetCachedTenantMappings(db *gorm.DB, cacheKey string, query string, args ...interface{}) []models.TenantRole {
    var mappings []models.TenantRole
    if db == nil {
        log.Printf("[TenantRouter] WARNING: Master DB is nil, cannot fetch tenant mappings")
        return mappings
    }
    
    if cache.RedisClient != nil {
        if cache.Get(cacheKey, &mappings) {
            return mappings
        }
    }
    
    db.Raw(query, args...).Scan(&mappings)
    
    // Never cache a negative/empty result. A freshly provisioned tenant role is
    // unreadable for a brief window (provisioning + role assignment happen across 
    // services), and caching an empty list for 24h would pin every later request
    // to the fallback (default) database long after the mapping exists.
    if cache.RedisClient != nil && len(mappings) > 0 {
        cache.Set(cacheKey, mappings, 24*time.Hour)
    }
    return mappings
}

func TenantMiddleware(db *gorm.DB, cfg *config.Config) gin.HandlerFunc {
	mgr := GetTenantManager(db, cfg)
	fallbackDB := cfg.GoDuck.Datasource.Database
	fallbackMongoDB := cfg.GoDuck.Datasource.MongoDB.Database

	return func(c *gin.Context) {
		if !cfg.GoDuck.Multitenancy.Enabled {
			if db == nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": "Master database connection is unavailable"})
				c.Abort()
				return
			}
			c.Set("tenantDB", db)
			c.Set("tenantDBConn", db)
			c.Next()
			return
		}

		userRolesInterface, exists := c.Get("UserRoles")
		if !exists {
			c.JSON(http.StatusUnauthorized, gin.H{"error": "No roles found in token"})
			c.Abort()
			return
		}

		roles, ok := userRolesInterface.([]interface{})
		if !ok {
			c.JSON(http.StatusUnauthorized, gin.H{"error": "Invalid roles format"})
			c.Abort()
			return
		}

		superAdminRole := strings.ToLower(cfg.GoDuck.Security.SuperAdminRole)
		var lowerRoles []string
		isAdmin := false
		for _, r := range roles {
			roleStr := strings.ToLower(fmt.Sprintf("%v", r))
			lowerRoles = append(lowerRoles, roleStr)
			if roleStr == "admin" || roleStr == "role_admin" || (superAdminRole != "" && roleStr == superAdminRole) {
				isAdmin = true
			}
		}

		siloConnections := make(map[string]*gorm.DB)
		mongoConnections := make(map[string]*mongo.Database)
        var mappings []models.TenantRole
        
		requestedTenantRaw := strings.ToLower(c.GetHeader("X-Tenant-ID"))
		var requestedTenants []string
		if requestedTenantRaw != "" {
			parts := strings.Split(requestedTenantRaw, ",")
			for _, p := range parts {
				trimmed := strings.TrimSpace(p)
				if trimmed != "" {
					requestedTenants = append(requestedTenants, trimmed)
				}
			}
		}

		sort.Strings(lowerRoles)
		sort.Strings(requestedTenants)

		if len(requestedTenants) > 0 && !cfg.GoDuck.Multitenancy.RequireRoleGrant {
			// Open mode (default): the opaque tenant UUID is a self-sufficient
			// credential. Any authenticated caller who presents a valid
			// X-Tenant-ID routes to its mapped silo(s), independent of which
			// realm role they hold -- that's the point of it being opaque and
			// handed out per-grant via GetMySilos rather than derivable from a
			// role name. (admin_db is still carved out below regardless of who asks.)
			cacheKey := GenerateCacheKey("tenant_roles_by_tenant", strings.Join(requestedTenants, ","))
			mappings = GetCachedTenantMappings(db, cacheKey, "SELECT role_name, db_name, is_primary FROM tenant_roles WHERE LOWER(tenant_id) IN ?", requestedTenants)
		} else if len(requestedTenants) > 0 {
			// Strict mode (multitenancy.require-role-grant: true): the tenant
			// UUID alone isn't enough -- the caller's own realm role must also
			// carry an explicit grant for that tenant (a tenant_roles row for
			// one of their roles AND that tenant_id). Lets an operator require
			// per-user provisioning onto secondary silos rather than trusting
			// possession of the UUID alone.
			cacheKey := GenerateCacheKey("tenant_roles_granted", strings.Join(lowerRoles, ","), strings.Join(requestedTenants, ","))
			mappings = GetCachedTenantMappings(db, cacheKey, "SELECT role_name, db_name, is_primary FROM tenant_roles WHERE LOWER(role_name) IN ? AND LOWER(tenant_id) IN ?", lowerRoles, requestedTenants)
		} else {
			// No explicit tenant requested: resolve the caller's default silo(s)
			// from their realm roles.
			cacheKey := GenerateCacheKey("tenant_roles", strings.Join(lowerRoles, ","))
			mappings = GetCachedTenantMappings(db, cacheKey, "SELECT role_name, db_name, is_primary FROM tenant_roles WHERE LOWER(role_name) IN ?", lowerRoles)
		}

		// Filter out unauthorized mappings (e.g. admin_db for non-admins)
		var authorizedMappings []models.TenantRole
		for _, m := range mappings {
			if m.DBName == "admin_db" && !isAdmin {
				continue
			}
			authorizedMappings = append(authorizedMappings, m)
		}
		mappings = authorizedMappings



        if len(mappings) == 0 {
             conn, err := mgr.GetDB(fallbackDB)
             if err != nil || conn == nil {
                  log.Printf("[TenantRouter] ERROR: Failed to resolve fallback DB (%s): %v", fallbackDB, err)
                  c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to resolve tenant fallback database connection"})
                  c.Abort()
                  return
             }
             siloConnections["fallback"] = conn
             c.Set("tenantDBConn", conn)

			 if cfg.GoDuck.Datasource.MongoDB.Enabled {
				mClient, err := mgr.GetMongoClient(fallbackMongoDB)
				if err != nil || mClient == nil {
					c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to resolve tenant fallback MongoDB connection"})
					c.Abort()
					return
				}
				mDB := mClient.Database(fallbackMongoDB)
				mongoConnections["fallback"] = mDB
				c.Set("tenantMongoDB", mDB)
			 }

             c.Set("primaryRole", "fallback")
        } else {
            isGenericRole := func(role string) bool {
                r := strings.ToLower(role)
                return r == "offline_access" || r == "uma_authorization" || strings.HasPrefix(r, "default-roles-")
            }

            // Sort by is_primary to ensure primary silo is selected, prioritizing dedicated roles over generic ones
            sort.Slice(mappings, func(i, j int) bool {
                if mappings[i].IsPrimary != mappings[j].IsPrimary {
                    return mappings[i].IsPrimary
                }
                gI := isGenericRole(mappings[i].RoleName)
                gJ := isGenericRole(mappings[j].RoleName)
                if gI != gJ {
                    return !gI
                }
                return false
            })

            for _, m := range mappings {
                conn, err := mgr.GetDB(m.DBName)
                if err == nil {
                    siloConnections[m.RoleName] = conn
                } else {
                    // Log loudly: GetDB fails closed, so an unreachable or
                    // unmigrated silo is dropped from the harvest set and the
                    // request would otherwise return a 200 with silently
                    // incomplete cross-silo results.
                    log.Printf("[TenantRouter] WARNING: excluding silo %s (role %s) from harvest: %v", m.DBName, m.RoleName, err)
                }

				if cfg.GoDuck.Datasource.MongoDB.Enabled {
					mClient, err := mgr.GetMongoClient(m.DBName)
					if err == nil {
						mongoConnections[m.RoleName] = mClient.Database(m.DBName)
					}
				}
            }

            // The FIRST one in our sorted list is the primary/lead silo for this request
            if len(mappings) > 0 {
                primaryConn, err := mgr.GetDB(mappings[0].DBName)
                if err != nil || primaryConn == nil {
                     c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to resolve primary tenant database connection"})
                     c.Abort()
                     return
                }
                c.Set("tenantDBConn", primaryConn)

				if cfg.GoDuck.Datasource.MongoDB.Enabled {
					mClient, err := mgr.GetMongoClient(mappings[0].DBName)
					if err != nil || mClient == nil {
						 c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to resolve primary tenant MongoDB connection"})
						 c.Abort()
						 return
					}
					c.Set("tenantMongoDB", mClient.Database(mappings[0].DBName))
				}

                c.Set("primaryRole", mappings[0].RoleName)
                log.Printf("[TenantRouter] Successfully routed request for roles [%s] to database: %s", strings.Join(requestedTenants, ","), mappings[0].DBName)
            }
        }

		c.Set("tenantSiloConns", siloConnections)
		c.Set("tenantMongoConnections", mongoConnections)
		c.Set("isAdmin", isAdmin)
		c.Next()
	}
}

func PublicTenantMiddleware(db *gorm.DB, cfg *config.Config) gin.HandlerFunc {
	mgr := GetTenantManager(db, cfg)
	fallbackDB := cfg.GoDuck.Datasource.Database
	fallbackMongoDB := cfg.GoDuck.Datasource.MongoDB.Database

	return func(c *gin.Context) {
		if !cfg.GoDuck.Multitenancy.Enabled {
			if db == nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": "Master database connection is unavailable"})
				c.Abort()
				return
			}
			c.Set("tenantDB", db)
			c.Set("tenantDBConn", db)
			c.Next()
			return
		}

        requestedTenantRaw := strings.ToLower(c.GetHeader("X-Tenant-ID"))
        var requestedTenants []string
        if requestedTenantRaw != "" {
            parts := strings.Split(requestedTenantRaw, ",")
            for _, p := range parts {
                trimmed := strings.TrimSpace(p)
                if trimmed != "" {
                    requestedTenants = append(requestedTenants, trimmed)
                }
            }
        }
        
        sort.Strings(requestedTenants)
        cacheKey := GenerateCacheKey("tenant_roles_public", strings.Join(requestedTenants, ","))
        
        var mappings []models.TenantRole
        if len(requestedTenants) > 0 {
            mappings = GetCachedTenantMappings(db, cacheKey, "SELECT db_name, is_primary FROM tenant_roles WHERE LOWER(tenant_id) IN ?", requestedTenants)
        } else {
            mappings = GetCachedTenantMappings(db, cacheKey, "SELECT db_name, is_primary FROM tenant_roles ORDER BY is_primary DESC, id ASC LIMIT 1")
        }



        dbName := fallbackDB
        mongoDbName := fallbackMongoDB
        if len(mappings) > 0 {
             dbName = mappings[0].DBName
             mongoDbName = mappings[0].DBName
        }

		tenantConn, err := mgr.GetDB(dbName)
		if err != nil {
			log.Printf("[TenantRouter] ERROR: Failed to resolve public tenant DB (%s): %v", dbName, err)
			c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to resolve tenant database connection"})
			c.Abort()
			return
		}

		c.Set("tenantDBConn", tenantConn)

		if cfg.GoDuck.Datasource.MongoDB.Enabled {
			mClient, err := mgr.GetMongoClient(mongoDbName)
			if err == nil && mClient != nil {
				c.Set("tenantMongoDB", mClient.Database(mongoDbName))
			}
		}

		c.Next()
	}
}
