package server

import (
	"context"
	kjwt "github.com/go-kratos/kratos/v2/middleware/auth/jwt"
	"github.com/go-kratos/kratos/v2/middleware/recovery"
	"github.com/go-kratos/kratos/v2/transport/grpc"
	"github.com/go-kratos/kratos/v2/middleware"
	"github.com/go-kratos/kratos/v2/metadata"
	"github.com/golang-jwt/jwt/v5"
    v1 "go-duck-hybrid-test/api/v1"
    "go-duck-hybrid-test/internal/service"
    "go-duck-hybrid-test/internal/repository"
    "go-duck-hybrid-test/config"
    "go-duck-hybrid-test/models"
    my_middleware "go-duck-hybrid-test/middleware"
	"gorm.io/gorm"
	"go.mongodb.org/mongo-driver/mongo"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"strings"
	"fmt"
	"sort"
)

func TenantServerInterceptor(conf *config.Config, db *gorm.DB) middleware.Middleware {
    mgr := my_middleware.GetTenantManager(db, conf)
    fallbackDB := conf.GoDuck.Datasource.Database
    fallbackMongoDB := conf.GoDuck.Datasource.MongoDB.Database

    return func(handler middleware.Handler) middleware.Handler {
        return func(ctx context.Context, req interface{}) (interface{}, error) {
            if !conf.GoDuck.Multitenancy.Enabled {
                ctx = context.WithValue(ctx, "tenantDBConn", db)
                return handler(ctx, req)
            }

            token, ok := kjwt.FromContext(ctx)
            if !ok { return handler(ctx, req) }
            
            claims, ok := token.(jwt.MapClaims)
            if !ok { return handler(ctx, req) }
            
            ra, ok := claims["realm_access"].(map[string]interface{})
            if !ok { return handler(ctx, req) }
            
            rolesInterface, ok := ra["roles"].([]interface{})
            if !ok { return handler(ctx, req) }

            superAdminRole := strings.ToLower(conf.GoDuck.Security.SuperAdminRole)
            // Normalize roles (lowercase)
            var lowerRoles []string
            isAdmin := false
            for _, r := range rolesInterface {
                roleStr := strings.ToLower(fmt.Sprintf("%v", r))
                lowerRoles = append(lowerRoles, roleStr)
                if roleStr == "admin" || roleStr == "role_admin" || (superAdminRole != "" && roleStr == superAdminRole) { isAdmin = true }
            }

            var requestedTenants []string
            if md, ok := metadata.FromServerContext(ctx); ok {
                val := md.Get("x-tenant-id")
                parts := strings.Split(val, ",")
                for _, p := range parts {
                    trimmed := strings.TrimSpace(p)
                    if trimmed != "" {
                        requestedTenants = append(requestedTenants, strings.ToLower(trimmed))
                    }
                }
            }

            sort.Strings(lowerRoles)
            sort.Strings(requestedTenants)

            var mappings []models.TenantRole
            if len(requestedTenants) > 0 && !conf.GoDuck.Multitenancy.RequireRoleGrant {
                cacheKey := my_middleware.GenerateCacheKey("tenant_roles_by_tenant_grpc", strings.Join(requestedTenants, ","))
                mappings = my_middleware.GetCachedTenantMappings(db, cacheKey, "SELECT role_name, db_name, is_primary FROM tenant_roles WHERE LOWER(tenant_id) IN ?", requestedTenants)
            } else if len(requestedTenants) > 0 {
                cacheKey := my_middleware.GenerateCacheKey("tenant_roles_granted_grpc", strings.Join(lowerRoles, ","), strings.Join(requestedTenants, ","))
                mappings = my_middleware.GetCachedTenantMappings(db, cacheKey, "SELECT role_name, db_name, is_primary FROM tenant_roles WHERE LOWER(role_name) IN ? AND LOWER(tenant_id) IN ?", lowerRoles, requestedTenants)
            } else {
                cacheKey := my_middleware.GenerateCacheKey("tenant_roles_grpc", strings.Join(lowerRoles, ","))
                mappings = my_middleware.GetCachedTenantMappings(db, cacheKey, "SELECT role_name, db_name, is_primary FROM tenant_roles WHERE LOWER(role_name) IN ?", lowerRoles)
            }

            siloConnections := make(map[string]*gorm.DB)
            mongoConnections := make(map[string]*mongo.Database)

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
                // Do not discard this error. GetDB fails closed when a silo cannot
                // be migrated, and storing a nil *gorm.DB here would satisfy the
                // repository layer's type assertion and panic on first use.
                conn, err := mgr.GetDB(fallbackDB)
                if err != nil || conn == nil {
                    return nil, status.Error(codes.Unavailable, "Fallback tenant database is unavailable.")
                }
                siloConnections["fallback"] = conn
                ctx = context.WithValue(ctx, "tenantDBConn", conn)

                if conf.GoDuck.Datasource.MongoDB.Enabled {
                    mClient, err := mgr.GetMongoClient(fallbackMongoDB)
                    if err == nil && mClient != nil {
                        mDB := mClient.Database(fallbackMongoDB)
                        mongoConnections["fallback"] = mDB
                        ctx = context.WithValue(ctx, "tenantMongoDB", mDB)
                    }
                }
            } else {
                isGenericRole := func(role string) bool {
                    r := strings.ToLower(role)
                    return r == "offline_access" || r == "uma_authorization" || strings.HasPrefix(r, "default-roles-")
                }

                // Sort mappings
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
                    if conn, err := mgr.GetDB(m.DBName); err == nil {
                        siloConnections[m.RoleName] = conn
                    }
                    if conf.GoDuck.Datasource.MongoDB.Enabled {
                        mClient, err := mgr.GetMongoClient(m.DBName)
                        if err == nil && mClient != nil {
                            mongoConnections[m.RoleName] = mClient.Database(m.DBName)
                        }
                    }
                }

                // Lead/Primary Silo DB
                primaryConn, err := mgr.GetDB(mappings[0].DBName)
                if err == nil && primaryConn != nil {
                    ctx = context.WithValue(ctx, "tenantDBConn", primaryConn)
                }
                if conf.GoDuck.Datasource.MongoDB.Enabled {
                    mClient, err := mgr.GetMongoClient(mappings[0].DBName)
                    if err == nil && mClient != nil {
                        ctx = context.WithValue(ctx, "tenantMongoDB", mClient.Database(mappings[0].DBName))
                    }
                }
            }

            ctx = context.WithValue(ctx, "tenantSiloConns", siloConnections)
            ctx = context.WithValue(ctx, "tenantMongoConnections", mongoConnections)
            return handler(ctx, req)
        }
    }
}

func NewGRPCServer(conf *config.Config, repo *repository.Repository) *grpc.Server {
	var opts = []grpc.ServerOption{
		grpc.Middleware(
			recovery.Recovery(),
			kjwt.Server(func(token *jwt.Token) (interface{}, error) {
				if _, ok := token.Method.(*jwt.SigningMethodRSA); !ok {
					return nil, fmt.Errorf("unexpected signing method: %v", token.Header["alg"])
				}
				kid, ok := token.Header["kid"].(string)
				if !ok {
					return nil, fmt.Errorf("missing kid header")
				}
				return my_middleware.GetPublicKeyByKid(kid, conf)
			}, kjwt.WithClaims(func() jwt.Claims { return &jwt.MapClaims{} })),
			TenantServerInterceptor(conf, repo.DB),
		),
	}
	if conf.GoDuck.Server.GRPC.Addr != "" {
		opts = append(opts, grpc.Address(conf.GoDuck.Server.GRPC.Addr))
	}
	srv := grpc.NewServer(opts...)
    
    // Register Services
    v1.RegisterRegionServiceServer(srv, service.NewRegionService(repo))
    v1.RegisterCountryServiceServer(srv, service.NewCountryService(repo))
    v1.RegisterLocationServiceServer(srv, service.NewLocationService(repo))
    v1.RegisterDepartmentServiceServer(srv, service.NewDepartmentService(repo))
    v1.RegisterTaskServiceServer(srv, service.NewTaskService(repo))
    v1.RegisterEmployeeServiceServer(srv, service.NewEmployeeService(repo))
    v1.RegisterJobServiceServer(srv, service.NewJobService(repo))
    v1.RegisterJobHistoryServiceServer(srv, service.NewJobHistoryService(repo))
    // go-duck-needle-add-grpc-service

	return srv
}
