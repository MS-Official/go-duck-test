package main

import (
	"context"
	"fmt"
	"log"
	"os/signal"
	"syscall"
	"time"

	"go-duck-hybrid-test/config"
	"go-duck-hybrid-test/logger"
	"go-duck-hybrid-test/router"
	"go-duck-hybrid-test/internal/server"
	"go-duck-hybrid-test/internal/worker"
    "go-duck-hybrid-test/internal/repository"
    "go-duck-hybrid-test/integrations/wso2"
    "go-duck-hybrid-test/services"
    "gorm.io/driver/postgres"
    "gorm.io/gorm"
    "net"
    "net/http"
    "github.com/improbable-eng/grpc-web/go/grpcweb"
)

func main() {
	// 1. Load Configuration
	appConfig, err := config.LoadConfig()
	if err != nil {
		log.Fatalf("Failed to load configuration: %v", err)
	}

	// 2. Initialize Logging
	logger.InitLogger(appConfig)
	logger.Info("Starting %s version %s...", appConfig.GoDuck.Name, appConfig.GoDuck.Version)

	// backgroundCtx is cancelled on SIGTERM/SIGINT so background workers stop on
	// purpose rather than being killed mid-write.
	//
	// This matters most for scale-down, which is routine rather than exceptional:
	// Kubernetes sends SIGTERM and waits (30s by default) before SIGKILL. Without
	// this, an in-flight scheduled task dies instantly and has to be recovered by
	// a later run. With it, the task usually gets to finish.
	backgroundCtx, stopBackground := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stopBackground()

	// 3. Setup Reusable Router (Initializes DB, Cache, etc.)
	r := router.SetupRouter(appConfig)

    // 4. Background Services (Only for standard binary deployment)
    // Initialize repository for Kratos
    masterDB, err := gorm.Open(postgres.Open(appConfig.GetDSN()), &gorm.Config{})
    if err == nil {
        repo := repository.NewRepository(masterDB)
        
        // Start Kratos gRPC Server
        go func() {
            grpcSrv := server.NewGRPCServer(appConfig, repo)
            logger.Info("Starting Kratos gRPC server on %s", appConfig.GoDuck.Server.GRPC.Addr)
            
            if appConfig.GoDuck.Server.GRPC.WebEnabled {
                // Powerup gRPC-Web with full CORS support for frontend browsers
                wrappedGrpc := grpcweb.WrapServer(grpcSrv.Server,
                    grpcweb.WithOriginFunc(func(origin string) bool { return true }), // Allow all origins
                    grpcweb.WithAllowedRequestHeaders([]string{"x-tenant-id", "authorization", "content-type", "x-grpc-web", "x-user-agent"}),
                )
                
                // We must wrap the grpcweb handler to properly handle preflight OPTIONS requests globally
                corsHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
                    w.Header().Set("Access-Control-Allow-Origin", "*")
                    w.Header().Set("Access-Control-Allow-Methods", "POST, GET, OPTIONS, PUT, DELETE")
                    w.Header().Set("Access-Control-Allow-Headers", "Accept, Content-Type, Content-Length, Accept-Encoding, X-CSRF-Token, Authorization, x-tenant-id, x-grpc-web, x-user-agent")
                    if r.Method == "OPTIONS" {
                        w.WriteHeader(http.StatusOK)
                        return
                    }
                    wrappedGrpc.ServeHTTP(w, r)
                })

                go func() {
                    webPort := fmt.Sprintf(":%d", appConfig.GoDuck.Server.GRPC.WebPort)
                    logger.Info("Starting gRPC-Web Proxy on %s", webPort)
                    if err := http.ListenAndServe(webPort, corsHandler); err != nil {
                        logger.Error("Failed to start gRPC-Web Proxy: %v", err)
                    }
                }()
            }
            
            if err := grpcSrv.Start(context.Background()); err != nil {
                logger.Error("Failed to start Kratos gRPC server: %v", err)
            }
        }()

        // Start Distributed Outbox Worker
        outboxWorker := worker.NewOutboxWorker(masterDB, appConfig)
        go outboxWorker.Start(backgroundCtx)

        // Start Background Scheduler (Cron Tasks)
        go services.StartScheduler(backgroundCtx)
    }

	// 5. Register with WSO2 API Manager (if enabled)
	if err := wso2.RegisterAPI(appConfig); err != nil {
		logger.Error("WSO2 API Manager Registration failed: %v", err)
	}

	// 6. Start HTTP Server
	port := fmt.Sprintf(":%d", appConfig.GoDuck.Server.REST.Port)
	
	fmt.Print(`*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+
*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+
*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+
  ____   ___        ____  _   _  ____  _  __
 / ___| / _ \      |  _ \| | | |/ ___|| |/ /
| |  _ | | | |_____| | | | | | | |    | ' / 
| |_| || |_| |_____| |_| | |_| | |___ | . \ 
 \____| \___/      |____/ \___/ \____||_|\_\

_______________________________________________
         GO-DUCK: The Evolutionary 
            Architecture Factory
                    v2.22.15
_______________________________________________
    🔴 REDESIGNED & DEVELOPED BY HEAVENSCODE
*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+
*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+
*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+*+
`)
	fmt.Println("🚀 GO-DUCK Application is Up and Running!")
	fmt.Println("--------------------------------------------------")
	localIP := getLocalIP()
	fmt.Printf("🌍 REST API Server:   http://localhost:%d  |  http://%s:%d\n", appConfig.GoDuck.Server.REST.Port, localIP, appConfig.GoDuck.Server.REST.Port)
	fmt.Printf("📖 Swagger UI:        http://localhost:%d/swagger\n", appConfig.GoDuck.Server.REST.Port)
	fmt.Printf("📚 Developer Guide:   http://localhost:%d/docs/web/index.html\n", appConfig.GoDuck.Server.REST.Port)
	fmt.Printf("⚡ Kratos gRPC:       %s\n", appConfig.GoDuck.Server.GRPC.Addr)
	if appConfig.GoDuck.Server.GRPC.WebEnabled {
		fmt.Printf("🌐 gRPC-Web Proxy:    :%d\n", appConfig.GoDuck.Server.GRPC.WebPort)
	}
	if appConfig.GoDuck.Server.WS.Enabled && appConfig.GoDuck.Server.WS.Port > 0 {
		fmt.Printf("🔌 Dedicated WS:      ws://%s:%d\n", localIP, appConfig.GoDuck.Server.WS.Port)
	}
	fmt.Println("--------------------------------------------------")

	logger.Info("Starting HTTP REST server on %s", port)

	srv := &http.Server{Addr: port, Handler: r}

	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("HTTP server failed: %v", err)
		}
	}()

	// Block until SIGTERM/SIGINT. Kubernetes sends SIGTERM on scale-down and
	// rolling deploys, so this is the normal path, not an error path.
	<-backgroundCtx.Done()
	logger.Info("Shutdown signal received. Draining...")

	// Stop accepting new requests and let in-flight ones finish. Background
	// workers observe the same cancelled context and wind down alongside.
	//
	// Keep this below the pod's terminationGracePeriodSeconds (default 30s),
	// otherwise Kubernetes SIGKILLs mid-drain and the effort is wasted.
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancelShutdown()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("Graceful shutdown did not complete cleanly: %v", err)
	} else {
		logger.Info("Shutdown complete.")
	}
}

// getLocalIP attempts to find the local network IPv4 address.
// If it cannot determine one, it defaults to localhost.
func getLocalIP() string {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return "127.0.0.1"
	}
	for _, address := range addrs {
		if ipnet, ok := address.(*net.IPNet); ok && !ipnet.IP.IsLoopback() {
			if ipnet.IP.To4() != nil {
				return ipnet.IP.String()
			}
		}
	}
	return "127.0.0.1"
}