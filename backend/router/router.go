package router

import (
    "context"
    "fmt"
    "encoding/json"
    "io"
    "log"
    "net/http"
    "os"
    "strings"
    // Used only by the startup tenant-silo migration sweep, which is not emitted
    // in serverless builds.
    "strconv"
    "sync"
    "sync/atomic"
    "time"

    "github.com/gin-gonic/gin"
    "go.mongodb.org/mongo-driver/mongo"
    "go.mongodb.org/mongo-driver/mongo/options"
    "go.opentelemetry.io/contrib/instrumentation/github.com/gin-gonic/gin/otelgin"
    "gorm.io/driver/postgres"
    "gorm.io/gorm"
    "gorm.io/plugin/opentelemetry/tracing"
    "github.com/prometheus/client_golang/prometheus/promhttp"
    "go-duck-hybrid-test/management"
    "go-duck-hybrid-test/middleware"
    "go-duck-hybrid-test/controllers"
    "go-duck-hybrid-test/models"
    "go-duck-hybrid-test/migrations"
    "go-duck-hybrid-test/graph"
    "go-duck-hybrid-test/ws"
    "go-duck-hybrid-test/config"
    "go-duck-hybrid-test/logger"
    "go-duck-hybrid-test/messaging"
    "go-duck-hybrid-test/cache"
    "go-duck-hybrid-test/resilience"
    "go-duck-hybrid-test/internal/storage"
    "go-duck-hybrid-test/internal/telemetry"
    "go-duck-hybrid-test/internal/search"
    "go-duck-hybrid-test/gosync"
    "go-duck-hybrid-test/services"
)

const compactWidgetHTML = `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Live Telemetry</title>
<style>
  html, body { margin: 0; padding: 0; width: 100%; height: 100%; background: #121212; color: #fff; font-family: system-ui, sans-serif; overflow: hidden; }
  .bento-grid { display: grid; grid-template-columns: 2fr 1fr; gap: 8px; width: 100%; height: 100%; padding: 8px; box-sizing: border-box; }
  .bento-col { display: flex; flex-direction: column; gap: 8px; height: 100%; }
  .bento-card { background: #1e1e1e; border-radius: 12px; display: flex; flex-direction: column; justify-content: center; align-items: center; position: relative; border: 1px solid #333; transition: all 0.2s; flex: 1; }
  .bento-title { position: absolute; top: 10px; left: 10px; font-size: 0.75rem; color: #888; text-transform: uppercase; letter-spacing: 1px; }
  .bento-badge { position: absolute; top: 10px; right: 10px; font-size: 0.6rem; padding: 2px 6px; border-radius: 4px; background: #e74c3c; color: #fff; display: none; }
  .bento-value { font-size: 2.5rem; font-weight: 700; color: #fff; margin-top: 15px; display: flex; align-items: baseline; gap: 4px; }
  .bento-value-small { font-size: 1.5rem; font-weight: 700; color: #fff; margin-top: 15px; display: flex; align-items: baseline; gap: 4px; }
  .bento-unit { font-size: 1rem; color: #888; font-weight: normal; }
  .bento-sub { font-size: 0.75rem; color: #666; margin-top: 5px; }
  
  @keyframes alarmFlash {
    0% { background: #1e1e1e; border-color: #333; }
    50% { background: rgba(231, 76, 60, 0.2); border-color: #e74c3c; box-shadow: 0 0 15px rgba(231, 76, 60, 0.4); }
    100% { background: #1e1e1e; border-color: #333; }
  }
  .alarm-active { animation: alarmFlash 1s infinite; }
  
  @media (max-width: 600px) {
    .bento-grid { grid-template-columns: 1fr; grid-template-rows: auto auto; overflow-y: auto; }
    .bento-card { min-height: 120px; }
  }
</style>
</head>
<body>
<div class="bento-grid">
  <div class="bento-card" id="card-cpu">
    <div class="bento-title" id="cpu-title">CPU</div>
    <div class="bento-badge" id="cpu-badge">QUOTA</div>
    <div class="bento-value"><span id="cpu-val">0</span><span class="bento-unit">%</span></div>
  </div>
  <div class="bento-col">
    <div class="bento-card" id="card-mem">
      <div class="bento-title">HEAP ALLOC</div>
      <div class="bento-value-small"><span id="mem-val">0</span><span class="bento-unit">%</span></div>
      <div class="bento-sub"><span id="mem-raw">0 / 0 MB</span></div>
    </div>
    <div class="bento-card" id="card-goroutines">
      <div class="bento-title">GOROUTINES</div>
      <div class="bento-value-small"><span id="go-val">0</span></div>
    </div>
    <div class="bento-card" id="card-uptime">
      <div class="bento-title">UPTIME</div>
      <div class="bento-value-small" style="font-size: 1rem;"><span id="up-val">-</span></div>
    </div>
  </div>
</div>
<script>
  // Apply custom background color if provided by Mission Control grid
  const bg = new URLSearchParams(window.location.search).get('bg');
  if (bg) {
    document.body.style.background = bg;
    document.querySelectorAll('.bento-card').forEach(c => {
      c.style.background = 'transparent';
      c.style.borderColor = 'rgba(255,255,255,0.1)';
    });
  }

  const evtSource = new EventSource('/api/system/stream');
  evtSource.addEventListener('metrics', function(e) {
    const data = JSON.parse(e.data);
    const sys = data.system;
    
    // CPU
    let cpuPct = 0;
    if (sys.is_pod_cpu_limited) {
      document.getElementById('cpu-title').innerText = 'CPU';
      document.getElementById('cpu-badge').style.display = 'block';
      cpuPct = sys.pod_cpu_limit_pct;
    } else {
      document.getElementById('cpu-title').innerText = 'PROCESS CPU';
      document.getElementById('cpu-badge').style.display = 'none';
      cpuPct = sys.process_cpu_usage;
    }
    document.getElementById('cpu-val').innerText = cpuPct.toFixed(1);
    
    if (cpuPct > 90) document.getElementById('card-cpu').classList.add('alarm-active');
    else document.getElementById('card-cpu').classList.remove('alarm-active');

    // Memory
    let memPct = 0;
    if (sys.total_mem_mb > 0) {
      memPct = (sys.heap_alloc_mb / sys.total_mem_mb) * 100;
    }
    document.getElementById('mem-val').innerText = memPct.toFixed(1);
    document.getElementById('mem-raw').innerText = sys.heap_alloc_mb + " / " + sys.total_mem_mb + " MB";
    
    if (memPct > 90) document.getElementById('card-mem').classList.add('alarm-active');
    else document.getElementById('card-mem').classList.remove('alarm-active');
    
    // Goroutines & Uptime
    document.getElementById('go-val').innerText = sys.goroutines || 0;
    document.getElementById('up-val').innerText = sys.uptime || '-';
  });
  evtSource.onerror = function() {
    document.getElementById('cpu-val').innerText = "OFF";
    document.getElementById('mem-val').innerText = "OFF";
    document.getElementById('mem-raw').innerText = "Disconnected";
  };
</script>
</body>
</html>`

const gridWidgetHTML = `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Mission Control Grid</title>
<style>
  html, body { margin: 0; padding: 0; width: 100%; height: 100%; background: #000; font-family: system-ui, sans-serif; overflow: auto; }
  .dashboard { display: grid; grid-template-columns: repeat(auto-fill, minmax(320px, 1fr)); grid-auto-rows: minmax(30vh, 1fr); gap: 15px; padding: 15px; box-sizing: border-box; }
  .grid-item { position: relative; width: 100%; height: 100%; background: #1a1a1a; border-radius: 12px; border: 1px solid #333; overflow: hidden; display: flex; flex-direction: column; transition: background 0.3s; }
  .grid-header { display: flex; justify-content: space-between; align-items: center; padding: 8px 12px; background: rgba(0,0,0,0.4); border-bottom: 1px solid rgba(255,255,255,0.1); }
  .grid-title { font-size: 0.85rem; font-weight: bold; color: #fff; text-transform: uppercase; letter-spacing: 1px; }
  .grid-actions { display: flex; gap: 8px; align-items: center; }
  .color-picker { width: 20px; height: 20px; padding: 0; border: none; border-radius: 4px; cursor: pointer; background: transparent; }
  .close-btn { background: transparent; color: #888; border: none; font-size: 1.2rem; cursor: pointer; line-height: 1; transition: color 0.2s; }
  .close-btn:hover { color: #e74c3c; }
  .grid-item iframe { width: 100%; flex: 1; border: none; }
  
  .add-item { height: 100%; display: flex; flex-direction: column; align-items: center; justify-content: center; cursor: pointer; transition: background 0.2s; color: #888; border: 2px dashed #444; border-radius: 12px; }
  .add-item:hover { background: #222; color: #fff; border-color: #666; }
  .add-icon { font-size: 3rem; font-weight: 300; margin-bottom: 10px; }
</style>
</head>
<body>
<div style="display: flex; gap: 10px; margin: 15px; align-items: center; background: #1a1a1a; padding: 10px; border-radius: 8px; border: 1px solid #333;">
  <span style="color: white; font-size: 0.9rem; font-weight: bold;">Fleet Registry Sync:</span>
  <span style="color: #888; font-size: 0.85rem; margin-right: auto;">Services added to the registry are automatically populated here.</span>
  <a href="/fleet" style="padding: 6px 15px; background: #3498db; color: white; text-decoration: none; border-radius: 4px; font-weight: bold; font-size: 0.85rem;">Manage Fleet Services</a>
</div>
<div class="dashboard" id="dashboard">
  <div class="add-item" id="add-btn" onclick="promptAddService()">
    <div class="add-icon">+</div>
    <div>Add Service</div>
  </div>
</div>
<script>
  let gridState = JSON.parse(localStorage.getItem('goduck_mission_control')) || [];
  let fleetRegistry = JSON.parse(localStorage.getItem('goduck_fleet_registry')) || [];
  let draggedItem = null;
  
  // Auto-import widgets from Fleet Registry
  fleetRegistry.forEach(service => {
    const targetUrl = service.protocol + '//' + service.host + ':' + service.port + '/api/system/widget';
    if(!gridState.some(w => w.url === targetUrl)) {
      gridState.push({
        id: Date.now().toString() + Math.random(),
        name: service.name + ' (:' + service.port + ')',
        url: targetUrl,
        color: '#1a1a1a'
      });
    }
  });

  function saveState() {
    localStorage.setItem('goduck_mission_control', JSON.stringify(gridState));
  }

  function renderGrid() {
    // Clear all grid items except add button
    document.querySelectorAll('.grid-item').forEach(el => el.remove());
    
    // Add default widget if state is completely empty
    if (gridState.length === 0) {
      gridState.push({ id: 'default', name: 'go-duck-hybrid-test (Host)', url: '/api/system/widget', color: '#1a1a1a' });
      saveState();
    }

    const dash = document.getElementById('dashboard');
    const addBtn = document.getElementById('add-btn');

    gridState.forEach(widget => {
      const wrapper = document.createElement('div');
      wrapper.className = 'grid-item';
      wrapper.style.backgroundColor = widget.color;
      
      const header = document.createElement('div');
      header.className = 'grid-header';
      
      const title = document.createElement('div');
      title.className = 'grid-title';
      title.innerText = widget.name;
      
      const actions = document.createElement('div');
      actions.className = 'grid-actions';
      
      const colorPicker = document.createElement('input');
      colorPicker.type = 'color';
      colorPicker.className = 'color-picker';
      colorPicker.value = widget.color || '#1a1a1a';
      colorPicker.title = 'Change Widget Color';
      colorPicker.onchange = (e) => {
        widget.color = e.target.value;
        saveState();
        renderGrid(); // Re-render to pass new color to iframe
      };
      
      const closeBtn = document.createElement('button');
      closeBtn.className = 'close-btn';
      closeBtn.innerHTML = '×';
      closeBtn.title = 'Remove Widget';
      closeBtn.onclick = () => {
        if(confirm("Remove " + widget.name + " from Mission Control?")) {
          gridState = gridState.filter(w => w.id !== widget.id);
          saveState();
          renderGrid();
        }
      };
      
      actions.appendChild(colorPicker);
      actions.appendChild(closeBtn);
      header.appendChild(title);
      header.appendChild(actions);
      
      const iframe = document.createElement('iframe');
      // Append color parameter to URL to theme the iframe natively
      try {
        const urlObj = new URL(widget.url, window.location.origin);
        urlObj.searchParams.set('bg', widget.color);
        iframe.src = urlObj.toString();
      } catch (e) {
        iframe.src = widget.url; // Fallback if URL is invalid
      }
      
      
      wrapper.appendChild(header);
      wrapper.appendChild(iframe);
      
      // Drag and Drop Logic
      wrapper.draggable = true;
      wrapper.addEventListener('dragstart', (e) => {
        draggedItem = widget;
        wrapper.style.opacity = '0.5';
      });
      wrapper.addEventListener('dragend', (e) => {
        wrapper.style.opacity = '1';
        draggedItem = null;
      });
      wrapper.addEventListener('dragover', (e) => {
        e.preventDefault(); // Necessary to allow drop
      });
      wrapper.addEventListener('drop', (e) => {
        e.preventDefault();
        if(draggedItem && draggedItem !== widget) {
          const fromIdx = gridState.indexOf(draggedItem);
          const toIdx = gridState.indexOf(widget);
          gridState.splice(fromIdx, 1);
          gridState.splice(toIdx, 0, draggedItem);
          saveState();
          renderGrid();
        }
      });

      dash.insertBefore(wrapper, addBtn);
    });
  }

  function promptAddService() {
    const name = prompt("Enter a Name for this Service (e.g., 'Auth Service'):");
    if (!name) return;
    
    const url = prompt("Enter the remote widget URL:\\n(e.g., http://localhost:8081/api/system/widget)");
    if (!url) return;
    
    gridState.push({
      id: Date.now().toString(),
      name: name,
      url: url,
      color: '#1a1a1a'
    });
    
    saveState();
    renderGrid();
  }

  // Initial render
  renderGrid();
</script>
</body>
</html>`

func SetupRouter(appConfig *config.Config) *gin.Engine {
    // 1. Initialize Logging & Observability
    logger.InitLogger(appConfig)
    
    // 2. Initialize OpenTelemetry Tracing
    _, err := telemetry.InitTelemetry(appConfig)
    if err != nil {
        log.Printf("Warning: Failed to initialize OpenTelemetry: %v", err)
    }

    // 3. Initialize Resilience Layer (Circuit Breaker)
    resilience.InitResilience(appConfig)

    // 4. Initialize Messaging (Dual-Broker: MQTT + NATS - Async)
    messaging.InitMQTT(appConfig)
    messaging.InitNATS(appConfig)

    // 5. Initialize Distributed Caching (Redis)
    cache.InitCache(appConfig)

    // 5b. Pre-warm JWKS Cache
    middleware.StartJWKSCacheWarmer(appConfig)

    // 6. Initialize Elasticsearch Engine (Spring-style Search)
    search.InitElasticsearch(appConfig)

    // 7. Initialize Storage Providers & Bootstrap Credentials
    if err := storage.InitStorage(appConfig); err != nil {
        log.Printf("Warning: Failed to bootstrap storage credentials: %v", err)
    }

    // 8. Initialize Hybrid-Store connections with Pool Tuning & Tracing
    var masterDB *gorm.DB
    if appConfig.GoDuck.Datasource.Host != "" {
        db, err := gorm.Open(postgres.Open(appConfig.GetDSN()), &gorm.Config{})
        if err != nil {
            log.Fatalf("Failed to connect to master database: %v", err)
        }
        masterDB = db

        // Inject GORM OTel Plugin
        if err := masterDB.Use(tracing.NewPlugin()); err != nil {
            log.Printf("Warning: Failed to inject GORM OTel plugin: %v", err)
        }

        sqlDB, _ := masterDB.DB()
        sqlDB.SetMaxOpenConns(appConfig.GoDuck.Datasource.MaxOpenConns)
        sqlDB.SetMaxIdleConns(appConfig.GoDuck.Datasource.MaxIdleConns)
        sqlDB.SetConnMaxLifetime(appConfig.GoDuck.Datasource.ConnMaxLifetime)

        if appConfig.GoDuck.Datasource.MigrationsEnabled {
            // 9. Auto-Migrate Master System Registry (Infrastructure)
            masterDB.AutoMigrate(&models.TenantRole{}, &models.APIUsage{}, &models.APIUsageHistory{}, &models.AuditLog{}, &models.DistributedOutbox{})

            // 10. Run Goose Migrations (The Modern Go-Native Way)
            if err := migrations.RunGoNativeMigrations(masterDB); err != nil {
                logger.Error("Goose Migration failed: %v", err)
            }
        } else {
            logger.Info("datasource.migrations-enabled=false: skipping startup migration checks")
        }

        // 10b. Initialize and Migrate Fallback DB if multi-tenancy is enabled and different from master DB
        //
        // NOTE TO FUTURE READERS: this block is currently unreachable, by construction.
        // Both variables below read the same setting (datasource.database), so the guard
        // is effectively `if x != x` and never fires. Nothing is lost today, because the
        // fallback and the master are the same database and the master is created and
        // migrated by step 10 above.
        //
        // The block is scaffolding for an idea that was never finished: giving the
        // fallback its own silo, separate from the master, as the shared landing place
        // for requests that resolve to no tenant mapping. Doing that properly means
        // introducing a dedicated config key, e.g.:
        //
        //     multitenancy:
        //       fallback-silo: "go_duck_fallback"    # defaults to datasource.database
        //
        // then sourcing fallbackDB from that key and leaving masterDBName on
        // datasource.database. The guard starts doing real work at that point: creating
        // the fallback database when absent and migrating it before traffic arrives.
        // Note that middleware/tenant_middleware.go and internal/server/grpc.go also
        // derive fallbackDB from datasource.database, so they must move to the same key
        // in the same change or routing and startup will disagree about which database
        // the fallback actually is.
        //
        // Until then, treat this as dead code: either finish it as described, or delete
        // the whole block. Do not "fix" it by changing the comparison -- that would send
        // every deployment down a path that has never executed.
        if appConfig.GoDuck.Multitenancy.Enabled && appConfig.GoDuck.Datasource.MigrationsEnabled {
            fallbackDB := appConfig.GoDuck.Datasource.Database
            masterDBName := appConfig.GoDuck.Datasource.Database
            if fallbackDB != masterDBName {
                var exists int
                masterDB.Raw("SELECT 1 FROM pg_database WHERE datname = ?", fallbackDB).Scan(&exists)
                if exists == 0 {
                    if err := masterDB.Exec(fmt.Sprintf("CREATE DATABASE \"%s\"", fallbackDB)).Error; err != nil {
                        log.Printf("Warning: Failed to create fallback database %s: %v", fallbackDB, err)
                    } else {
                        log.Printf("✅ Created fallback database: %s", fallbackDB)
                    }
                }

                // Run tenant migrations on the fallback database.
                // GetDB migrates as part of first use, so no separate call is needed.
                mgr := middleware.GetTenantManager(masterDB, appConfig)
                if _, err := mgr.GetDB(fallbackDB); err != nil {
                    log.Printf("Warning: Failed to prepare fallback database %s: %v", fallbackDB, err)
                } else {
                    log.Printf("✅ Migrated fallback database: %s", fallbackDB)
                }
            }

            // 10c. Migrate all provisioned tenant silos before serving traffic.
            //
            // Runs with bounded concurrency: a fleet of 100+ silos migrated one
            // at a time makes boot time scale linearly and stalls rolling
            // deploys. Goose takes a per-database advisory lock, so parallel
            // silos here (and other pods booting at the same time) are safe.
            //
            // A silo that fails is logged and skipped rather than aborting boot,
            // so one broken tenant cannot keep the whole service down. Such a
            // silo stays unmigrated and will fail closed on request, and the
            // cold path retries setup on the next request.
            var tenantRoles []models.TenantRole
            if err := masterDB.Find(&tenantRoles).Error; err == nil {
                mgr := middleware.GetTenantManager(masterDB, appConfig)

                // Read from the environment rather than config.Config: router.go is
                // regenerated on every run while config/config.go is skipped under
                // --preserve-root, so a new config field here would break the build
                // on upgrade.
                workers := 8
                if v := os.Getenv("GO_DUCK_MIGRATION_CONCURRENCY"); v != "" {
                    if parsed, err := strconv.Atoi(v); err == nil && parsed > 0 {
                        workers = parsed
                    }
                }
                if workers > len(tenantRoles) {
                    workers = len(tenantRoles)
                }

                if workers > 0 {
                    var wg sync.WaitGroup
                    var failed atomic.Int64
                    siloCh := make(chan models.TenantRole)

                    for i := 0; i < workers; i++ {
                        wg.Add(1)
                        go func() {
                            defer wg.Done()
                            for tenant := range siloCh {
                                if _, err := mgr.GetDB(tenant.DBName); err != nil {
                                    failed.Add(1)
                                    log.Printf("Warning: Failed to migrate tenant %s silo %s: %v", tenant.RoleName, tenant.DBName, err)
                                    continue
                                }
                                log.Printf("✅ Migrated tenant silo: %s", tenant.DBName)
                            }
                        }()
                    }

                    for _, tenant := range tenantRoles {
                        siloCh <- tenant
                    }
                    close(siloCh)
                    wg.Wait()

                    if n := failed.Load(); n > 0 {
                        log.Printf("⚠️  %d of %d tenant silos failed to migrate; they will fail closed until repaired", n, len(tenantRoles))
                    }
                }
            }
        }
    }

    var masterMongo *mongo.Client
    _ = masterMongo // Skip unused variable error if no MongoDB entities exist

    if appConfig.GoDuck.Datasource.MongoDB.Enabled {
        ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
        defer cancel()
        client, err := mongo.Connect(ctx, options.Client().ApplyURI(appConfig.GetMongoURI()))
        if err != nil {
            log.Fatalf("Failed to connect to master MongoDB: %v", err)
        }
        masterMongo = client
        log.Println("✅ Connected to master MongoDB")
    }

    // Intercept Gin standard output for the live log stream
    gin.DefaultWriter = io.MultiWriter(os.Stdout, logger.GlobalLogBroker)
    r := gin.Default()

    // 11. Global Middleware (OTel, Rate Limit & CORS)
    if appConfig.GoDuck.Telemetry.OTel.Enabled {
        r.Use(otelgin.Middleware(appConfig.GoDuck.Name))
    }
    r.Use(middleware.RateLimitMiddleware(appConfig))
    r.Use(middleware.CORSMiddleware(appConfig))

    // Access Policy engine (OPA-style ALLOW/DENY rules).
    //
    // Registered globally and ahead of the route groups on purpose: it is a
    // single decision point, so it can also govern root-level public routes such
    // as /api/system/metrics that never pass through a group's JWT middleware.
    // It resolves and validates identity itself when the context does not
    // already carry one.
    //
    // Purely additive: with no rules in the table, every request is allowed and
    // behaviour is identical to before the engine existed.
    r.Use(middleware.AccessPolicyMiddleware(masterDB, appConfig))

    if appConfig.GoDuck.Telemetry.Metrics.PrometheusEnabled || appConfig.GoDuck.Telemetry.Metrics.StreamEnabled {
        r.Use(telemetry.MetricsTrackingMiddleware(appConfig))
    }

    // Health Check
    r.GET("/health", func(c *gin.Context) {
        c.JSON(http.StatusOK, gin.H{"status": "UP"})
    })

    // Prometheus Metrics
    if appConfig.GoDuck.Telemetry.Metrics.PrometheusEnabled {
        r.GET("/metrics", gin.WrapH(promhttp.Handler()))
    }

    // Full JSON System Metrics (JHipster Parity)
    if appConfig.GoDuck.Telemetry.Metrics.PrometheusEnabled || appConfig.GoDuck.Telemetry.Metrics.StreamEnabled {
        metricsHandler := func(c *gin.Context) {
            sysMetrics := telemetry.CollectSystemMetrics()
            appMetrics := telemetry.GetGlobalMetrics()

            appMetrics.Mu.RLock()
            defer appMetrics.Mu.RUnlock()

            c.JSON(http.StatusOK, gin.H{
                "system": sysMetrics,
                "endpoints": appMetrics.Endpoints,
                "status_codes": appMetrics.StatusCodes,
                "failed_calls": appMetrics.FailedCalls,
            })
        }
        
        r.GET("/api/system/metrics", metricsHandler)

        apiPref := appConfig.GoDuck.Server.REST.ApiPathPrefix
        if apiPref == "" {
            apiPref = "/api"
        }
        r.GET(apiPref + "/system/metrics", metricsHandler)
    }

    // Live Server Logs Stream (SSE)
    if appConfig.GoDuck.Telemetry.Metrics.StreamEnabled {
        r.GET("/api/system/logs/stream", func(c *gin.Context) {
            c.Header("Content-Type", "text/event-stream")
            c.Header("Cache-Control", "no-cache")
            c.Header("Connection", "keep-alive")
            c.Header("Access-Control-Allow-Origin", "*")

            clientChan := make(chan []byte, 100)
            logger.GlobalLogBroker.AddClient(clientChan)

            defer func() {
                logger.GlobalLogBroker.RemoveClient(clientChan)
            }()

            c.Stream(func(w io.Writer) bool {
                select {
                case <-c.Request.Context().Done():
                    return false
                case msg := <-clientChan:
                    c.SSEvent("log", string(msg))
                    return true
                }
            })
        })
    }

    // Cron Job API Hook for Kubernetes/Serverless
    r.POST("/api/system/cron", services.TriggerCronHandler)

    // Real-Time System Stream (SSE)
    if appConfig.GoDuck.Telemetry.Metrics.StreamEnabled {
        r.GET("/api/system/stream", func(c *gin.Context) {
            c.Header("Content-Type", "text/event-stream")
            c.Header("Cache-Control", "no-cache")
            c.Header("Connection", "keep-alive")
            c.Header("Access-Control-Allow-Origin", "*")

            clientChan := make(chan *telemetry.AppMetrics, 100)
            telemetry.GlobalMetricsBroker.AddClient(clientChan)

            defer func() {
                telemetry.GlobalMetricsBroker.RemoveClient(clientChan)
            }()

            c.Stream(func(w io.Writer) bool {
                select {
                case <-c.Request.Context().Done():
                    return false
                case appMetrics := <-clientChan:
                    sysMetrics := telemetry.CollectSystemMetrics()
                    c.SSEvent("metrics", gin.H{
                        "system": sysMetrics,
                        "endpoints": appMetrics.Endpoints,
                        "status_codes": appMetrics.StatusCodes,
                        "failed_calls": appMetrics.FailedCalls,
                    })
                    return true
                }
            })
        })

        // Compact Bento Telemetry Widget
        r.GET("/api/system/widget", func(c *gin.Context) {
            c.Data(200, "text/html; charset=utf-8", []byte(compactWidgetHTML))
        })

        // Mission Control Iframe Grid
        r.GET("/api/system/grid", func(c *gin.Context) {
            c.Data(200, "text/html; charset=utf-8", []byte(gridWidgetHTML))
        })
    }

    // Global MQTT Publish API
    if appConfig.GoDuck.Messaging.MQTT.Enabled {
        r.POST("/api/system/mqtt/publish", func(c *gin.Context) {
            var payload struct {
                Topic    string      `json:"topic" binding:"required"`
                Payload  interface{} `json:"payload" binding:"required"`
                QoS      byte        `json:"qos"`
                Retained bool        `json:"retained"`
            }
            if err := c.ShouldBindJSON(&payload); err != nil {
                c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
                return
            }
            
            if messaging.MQTTClient == nil || !messaging.MQTTClient.IsConnected() {
                c.JSON(http.StatusServiceUnavailable, gin.H{"error": "MQTT broker is not connected"})
                return
            }
            
            // Convert payload to bytes if it's not already a string
            var payloadBytes []byte
            if str, ok := payload.Payload.(string); ok {
                payloadBytes = []byte(str)
            } else {
                var err error
                payloadBytes, err = json.Marshal(payload.Payload)
                if err != nil {
                    c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid payload format"})
                    return
                }
            }

            token := messaging.MQTTClient.Publish(payload.Topic, payload.QoS, payload.Retained, payloadBytes)
            token.Wait()
            if err := token.Error(); err != nil {
                c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
                return
            }
            
            c.JSON(http.StatusOK, gin.H{"message": "Published successfully", "topic": payload.Topic})
        })
    }

    apiPrefix := appConfig.GoDuck.Server.REST.ApiPathPrefix
    if apiPrefix == "" {
        apiPrefix = "/api"
    }

    // Swagger Docs & UI
    // Expose standard OpenAPI endpoints (JHipster / Spring / WSO2 compatibility)
    r.GET("/v3/api-docs", serveDynamicSwagger(appConfig))
    r.GET("/swagger.json", serveDynamicSwagger(appConfig)) // Legacy fallback
    if apiPrefix != "" && apiPrefix != "/" {
        r.GET(apiPrefix+"/v3/api-docs", serveDynamicSwagger(appConfig))
        r.GET(apiPrefix+"/swagger.json", serveDynamicSwagger(appConfig))
    }
    r.StaticFile("/api/mqtt-topics", "./docs/mqtt_topics.json5")
    r.StaticFile("/logo.png", "./docs/web/logo.png")
    
    // Fleet Discovery UI
    r.GET("/fleet", func(c *gin.Context) {
        fleetHTML := `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <title>Fleet Discovery Registry</title>
  <style>
    html, body { margin: 0; padding: 0; font-family: 'Inter', system-ui, sans-serif; background: #0b0f19; color: #f1f5f9; height: 100%; display: flex; flex-direction: column; align-items: center; background-image: radial-gradient(circle at top right, rgba(59, 130, 246, 0.15) 0%, transparent 40%), radial-gradient(circle at bottom left, rgba(16, 185, 129, 0.15) 0%, transparent 40%); }
    .container { max-width: 900px; width: 100%; padding: 60px 20px; }
    h1 { font-size: 3rem; margin-bottom: 10px; font-weight: 800; background: linear-gradient(135deg, #60a5fa, #34d399); -webkit-background-clip: text; -webkit-text-fill-color: transparent; letter-spacing: -1px; }
    p { color: #94a3b8; margin-bottom: 40px; font-size: 1.1rem; }
    .card { background: rgba(30, 41, 59, 0.4); backdrop-filter: blur(12px); -webkit-backdrop-filter: blur(12px); border: 1px solid rgba(255, 255, 255, 0.05); border-radius: 16px; padding: 30px; margin-bottom: 30px; box-shadow: 0 20px 40px -10px rgba(0, 0, 0, 0.5); transition: transform 0.3s ease, border-color 0.3s ease; }
    .card:hover { border-color: rgba(255, 255, 255, 0.1); transform: translateY(-2px); }
    .flex-row { display: flex; gap: 12px; align-items: center; flex-wrap: wrap; }
    input[type="text"], input[type="number"] { background: rgba(15, 23, 42, 0.6); border: 1px solid rgba(71, 85, 105, 0.4); color: white; padding: 12px 18px; border-radius: 10px; outline: none; transition: all 0.2s ease; font-family: inherit; font-size: 0.95rem; }
    input:focus { border-color: #3b82f6; box-shadow: 0 0 0 3px rgba(59, 130, 246, 0.2); background: rgba(15, 23, 42, 0.9); }
    button { background: linear-gradient(135deg, #3b82f6, #2563eb); color: white; border: none; padding: 12px 24px; border-radius: 10px; font-weight: 600; cursor: pointer; transition: all 0.2s ease; font-family: inherit; box-shadow: 0 4px 10px rgba(37, 99, 235, 0.3); font-size: 0.95rem; }
    button:hover { transform: translateY(-1px); box-shadow: 0 6px 15px rgba(37, 99, 235, 0.4); }
    button:disabled { background: #475569; box-shadow: none; cursor: not-allowed; transform: none; }
    table { width: 100%; border-collapse: collapse; margin-top: 15px; }
    th, td { text-align: left; padding: 16px 12px; border-bottom: 1px solid rgba(255,255,255,0.05); }
    th { color: #64748b; font-size: 0.85rem; text-transform: uppercase; letter-spacing: 0.1em; font-weight: 600; }
    .btn-remove { background: rgba(239, 68, 68, 0.1); color: #ef4444; padding: 6px 12px; font-size: 0.8rem; box-shadow: none; border: 1px solid rgba(239, 68, 68, 0.2); }
    .btn-remove:hover { background: rgba(239, 68, 68, 0.2); transform: none; box-shadow: none; }
    .badge { background: rgba(16, 185, 129, 0.15); color: #10b981; padding: 4px 10px; border-radius: 20px; font-size: 0.75rem; font-weight: 600; border: 1px solid rgba(16, 185, 129, 0.3); }
    .nav-link { color: #94a3b8; text-decoration: none; padding: 8px 16px; border-radius: 8px; transition: all 0.2s ease; background: rgba(255,255,255,0.02); border: 1px solid rgba(255,255,255,0.05); font-weight: 500; font-size: 0.9rem; margin-left: 10px; }
    .nav-link:hover { color: #fff; background: rgba(255,255,255,0.08); border-color: rgba(255,255,255,0.15); }
  </style>
</head>
<body>
  <div class="container">
    <div style="display: flex; justify-content: space-between; align-items: center;">
      <div>
        <h1>Fleet Discovery</h1>
        <p>Manage the decentralized registry of known GO-DUCK microservices.</p>
      </div>
      <div>
        <a href="/swagger" class="nav-link">Back to Swagger</a>
        <a href="/api/system/grid" class="nav-link" style="color: #34d399; border-color: rgba(52, 211, 153, 0.2);">Mission Control Grid</a>
      </div>
    </div>

    <div class="card">
      <h3 style="margin-top: 0; margin-bottom: 15px;">Port Range Scanner</h3>
      <div class="flex-row">
        <input type="text" id="scan-host" placeholder="Target Host/IP" style="flex: 1;" title="Leave empty for current host" />
        <input type="number" id="scan-start" placeholder="Start Port" value="8080" style="width: 100px;" />
        <span style="color: #64748b;">to</span>
        <input type="number" id="scan-end" placeholder="End Port" value="8085" style="width: 100px;" />
        <button id="scan-btn" onclick="scanNetwork()">Scan Host</button>
      </div>
      <p id="scan-status" style="margin-top: 15px; margin-bottom: 0; font-size: 0.9rem; color: #10b981;"></p>
    </div>

    <div class="card">
      <h3 style="margin-top: 0; margin-bottom: 15px;">Manual Entry</h3>
      <div class="flex-row">
        <input type="text" id="manual-protocol" value="http:" style="width: 70px;" />
        <input type="text" id="manual-host" placeholder="Host / IP (e.g., 10.0.0.5)" style="flex: 1;" />
        <input type="number" id="manual-port" placeholder="Port" style="width: 100px;" />
        <button id="manual-btn" onclick="addManual()">Verify & Add</button>
      </div>
    </div>

    <div class="card">
      <h3 style="margin-top: 0; margin-bottom: 15px;">Active Registry (<span id="registry-count">0</span>)</h3>
      <table id="registry-table">
        <thead>
          <tr>
            <th>Service Name</th>
            <th>Address</th>
            <th>Status</th>
            <th>Actions</th>
          </tr>
        </thead>
        <tbody id="registry-body">
          <!-- Populated by JS -->
        </tbody>
      </table>
    </div>
  </div>

  <script>
    let registry = JSON.parse(localStorage.getItem('goduck_fleet_registry')) || [];

    document.getElementById('scan-host').value = window.location.hostname;

    function saveRegistry() {
      localStorage.setItem('goduck_fleet_registry', JSON.stringify(registry));
      renderTable();
    }

    function renderTable() {
      const tbody = document.getElementById('registry-body');
      tbody.innerHTML = '';
      document.getElementById('registry-count').innerText = registry.length;
      
      if (registry.length === 0) {
        tbody.innerHTML = '<tr><td colspan="4" style="text-align: center; color: #64748b; padding: 40px 20px; font-size: 1.05rem; background: rgba(0,0,0,0.1); border-radius: 8px;">Registry is empty. Scan or add services above.</td></tr>';
        return;
      }

      registry.forEach((srv, idx) => {
        const tr = document.createElement('tr');
        tr.innerHTML = 
          '<td style="font-weight: 600; color: #e2e8f0;">' + srv.name + '</td>' +
          '<td style="font-family: monospace; color: #94a3b8;">' + srv.protocol + '//' + srv.host + ':' + srv.port + '</td>' +
          '<td><span class="badge">Verified</span></td>' +
          '<td><button class="btn-remove" onclick="removeService(' + idx + ')">Remove</button></td>';
        tbody.appendChild(tr);
      });
    }

    window.removeService = function(idx) {
      registry.splice(idx, 1);
      saveRegistry();
    };

    function addService(protocol, host, port, name) {
      // Check if exists
      const existingIdx = registry.findIndex(s => s.host === host && parseInt(s.port) === parseInt(port));
      if (existingIdx !== -1) {
        registry[existingIdx].name = name; // Update name
      } else {
        registry.push({ protocol, host, port, name });
      }
      saveRegistry();
    }

    window.scanNetwork = async function() {
      let host = document.getElementById('scan-host').value.trim() || window.location.hostname;
      const start = parseInt(document.getElementById('scan-start').value);
      const end = parseInt(document.getElementById('scan-end').value);
      const btn = document.getElementById('scan-btn');
      const status = document.getElementById('scan-status');

      if(isNaN(start) || isNaN(end) || start > end) return alert('Invalid port range');
      
      btn.disabled = true;
      btn.innerText = 'Scanning...';
      status.innerText = 'Scanning ports ' + start + ' to ' + end + ' on ' + host + '...';
      
      let foundCount = 0;
      const promises = [];
      const protocol = window.location.protocol;
      
      for(let p = start; p <= end; p++) {
        const url = protocol + '//' + host + ':' + p + '/swagger.json';
        promises.push(
          fetch(url, { signal: AbortSignal.timeout(1500) })
            .then(res => res.ok ? res.json() : Promise.reject())
            .then(data => {
              const title = data?.info?.title || ('Service on ' + p);
              addService(protocol, host, p, title);
              foundCount++;
            }).catch(() => null)
        );
      }
      
      await Promise.all(promises);
      
      btn.disabled = false;
      btn.innerText = 'Scan Host';
      status.innerText = foundCount > 0 ? ('Discovered and added ' + foundCount + ' services!') : 'No services responded in range.';
      setTimeout(() => status.innerText = '', 5000);
    };

    window.addManual = async function() {
      const protocol = document.getElementById('manual-protocol').value.trim();
      const host = document.getElementById('manual-host').value.trim();
      const port = document.getElementById('manual-port').value.trim();
      const btn = document.getElementById('manual-btn');
      
      if(!host || !port) return alert('Host and Port are required');
      
      btn.disabled = true;
      btn.innerText = 'Verifying...';
      
      try {
        const url = protocol + '//' + host + ':' + port + '/swagger.json';
        const res = await fetch(url, { signal: AbortSignal.timeout(3000) });
        if(!res.ok) throw new Error('Bad status');
        const data = await res.json();
        const title = data?.info?.title || ('Service on ' + port);
        
        addService(protocol, host, port, title);
        document.getElementById('manual-host').value = '';
        document.getElementById('manual-port').value = '';
        
      } catch (e) {
        alert('Could not verify service at ' + protocol + '//' + host + ':' + port + '. Make sure CORS is enabled and it is reachable.');
      }
      
      btn.disabled = false;
      btn.innerText = 'Verify & Add';
    };

    // Initial render
    renderTable();
  </script>
</body>
</html>`
        c.Data(200, "text/html; charset=utf-8", []byte(fleetHTML))
    })
    swaggerHandler := func(c *gin.Context) {
        swaggerHTML := `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <title>Swagger UI (Secured)</title>
  <link rel="stylesheet" type="text/css" href="https://cdnjs.cloudflare.com/ajax/libs/swagger-ui/4.15.5/swagger-ui.css" />
  <script src="https://cdn.jsdelivr.net/npm/keycloak-js@24.0.4/dist/keycloak.min.js"></script>
  <script src="https://unpkg.com/mqtt/dist/mqtt.min.js"></script>
  <style>
    html { box-sizing: border-box; overflow: -moz-scrollbars-vertical; overflow-y: scroll; }
    *, *:before, *:after { box-sizing: inherit; }
    body { margin:0; background: #fafafa; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif; }
    
    .top-nav {
      background: #0f172a;
      border-bottom: 1px solid rgba(255, 255, 255, 0.08);
      padding: 14px 28px;
      display: flex;
      justify-content: space-between;
      align-items: center;
      flex-wrap: wrap;
      row-gap: 10px;
      position: sticky;
      top: 0;
      width: 100%;
      z-index: 1000;
      box-shadow: 0 4px 12px -4px rgba(0, 0, 0, 0.35);
    }

    .nav-brand {
      font-weight: 700;
      font-size: 1.05rem;
      color: #f1f5f9;
      letter-spacing: -0.01em;
      display: flex;
      align-items: center;
      gap: 12px;
    }

    .nav-brand-meta {
      font-size: 0.68em;
      font-weight: 500;
      color: #64748b;
      letter-spacing: 0.02em;
      display: flex;
      align-items: center;
      gap: 6px;
      margin-top: 2px;
    }

    .env-badge {
      display: inline-flex;
      align-items: center;
      gap: 4px;
      padding: 1px 6px;
      border-radius: 4px;
      font-size: 0.72rem;
      font-weight: 700;
      text-transform: uppercase;
      letter-spacing: 0.05em;
    }
    .env-badge.env-prod { background: rgba(239, 68, 68, 0.2); color: #f87171; border: 1px solid rgba(239, 68, 68, 0.4); }
    .env-badge.env-stage, .env-badge.env-staging { background: rgba(245, 158, 11, 0.2); color: #fbbf24; border: 1px solid rgba(245, 158, 11, 0.4); }
    .env-badge.env-dev, .env-badge.env-development { background: rgba(34, 197, 94, 0.2); color: #4ade80; border: 1px solid rgba(34, 197, 94, 0.4); }
    .env-badge.env-default { background: rgba(148, 163, 184, 0.2); color: #94a3b8; border: 1px solid rgba(148, 163, 184, 0.4); }

    .nav-controls {
      display: flex;
      align-items: center;
      gap: 10px;
      flex-wrap: wrap;
    }

    .tenant-input {
      padding: 7px 12px;
      border: 1px solid #334155;
      border-radius: 6px;
      background: #1e293b;
      color: #e2e8f0;
      font-size: 0.85rem;
      outline: none;
      transition: border-color 0.2s;
    }

    .tenant-input::placeholder {
      color: #64748b;
    }

    .tenant-input:focus {
      border-color: #3b82f6;
    }

    .btn {
      padding: 7px 14px;
      border-radius: 6px;
      border: 1px solid transparent;
      font-weight: 600;
      font-size: 0.82rem;
      cursor: pointer;
      transition: transform 0.15s ease, filter 0.15s ease, background 0.15s ease;
      color: #f1f5f9;
      white-space: nowrap;
    }

    .btn:hover {
      transform: translateY(-1px);
      filter: brightness(1.12);
    }

    .btn-login {
      background: #2563eb;
    }

    .btn-login:hover {
      background: #1d4ed8;
    }

    .btn-logout {
      background: #dc2626;
      display: none;
    }

    .btn-logout:hover {
      background: #b91c1c;
    }

    .status-indicator {
      display: flex;
      align-items: center;
      gap: 7px;
      font-size: 0.82rem;
      color: #94a3b8;
      padding: 0 2px;
    }

    .dot {
      width: 7px;
      height: 7px;
      border-radius: 50%;
      background: #475569;
    }

    .dot.active {
      background: #22c55e;
      box-shadow: 0 0 6px #22c55e;
    }

    /* MQTT Topics Viewer */
    #mqtt-modal {
      display: none;
      position: fixed;
      top: 0; left: 0; width: 100%; height: 100%;
      background: rgba(0,0,0,0.6);
      z-index: 2000;
      justify-content: center;
      align-items: center;
    }
    .mqtt-content {
      background: rgba(15, 23, 42, 0.95);
      backdrop-filter: blur(12px);
      width: 95%; height: 95vh; max-width: 1600px;
      border-radius: 12px;
      padding: 24px;
      color: #e2e8f0;
      position: relative;
      box-shadow: 0 25px 50px -12px rgba(0,0,0,0.5);
      display: flex;
      flex-direction: column;
      border: 1px solid rgba(255,255,255,0.1);
    }
    .mqtt-header {
      display: flex;
      justify-content: space-between;
      align-items: center;
      margin-bottom: 20px;
      border-bottom: 1px solid rgba(255,255,255,0.1);
      padding-bottom: 16px;
    }
    .mqtt-close { color: #94a3b8; cursor: pointer; font-size: 2rem; transition: color 0.2s; line-height: 1; }
    .mqtt-close:hover { color: white; }
    
    .mqtt-dl-group {
      display: flex;
      gap: 10px;
      align-items: center;
    }
    .mqtt-dl { 
      background: rgba(255,255,255,0.1); 
      color: #e2e8f0; 
      border: 1px solid rgba(255,255,255,0.2); 
      padding: 8px 16px; 
      cursor: pointer; 
      border-radius: 6px; 
      font-weight: 500;
      transition: all 0.2s;
    }
    .mqtt-dl:hover { background: rgba(255,255,255,0.2); transform: translateY(-1px); }
    .mqtt-dl.primary { background: #3b82f6; border-color: #3b82f6; color: white; }
    .mqtt-dl.primary:hover { background: #2563eb; }
    
    /* Modern MQTT Table */
    .mqtt-table-container {
      flex: 1;
      overflow-y: auto;
      border-radius: 8px;
      border: 1px solid rgba(255,255,255,0.1);
      background: rgba(0,0,0,0.2);
    }
    .mqtt-table {
      width: 100%;
      border-collapse: collapse;
      text-align: left;
    }
    .mqtt-table th {
      background: rgba(255,255,255,0.05);
      padding: 16px;
      font-weight: 600;
      color: #94a3b8;
      position: sticky;
      top: 0;
      z-index: 10;
      border-bottom: 1px solid rgba(255,255,255,0.1);
    }
    .mqtt-table td {
      padding: 16px;
      border-bottom: 1px solid rgba(255,255,255,0.05);
      vertical-align: middle;
    }
    .mqtt-table tr:hover td {
      background: rgba(255,255,255,0.03);
    }
    .topic-cell {
      font-family: monospace;
      color: #38bdf8;
      font-size: 1.05rem;
    }
    .purpose-cell {
      color: #cbd5e1;
      line-height: 1.5;
    }

    
    .syntax-punct { color: #ff0000; }
    
    /* Interactive MQTT Actions */
    .mqtt-action-btn {
      margin-left: 10px; padding: 2px 8px; border: none; border-radius: 4px;
      font-size: 0.8rem; font-weight: bold; color: white; cursor: pointer;
      vertical-align: middle;
    }
    #mqtt-action-modal {
      display: none; position: fixed; top: 0; left: 0; width: 100%; height: 100%;
      background: rgba(0,0,0,0.8); z-index: 3000; justify-content: center; align-items: center;
    }
    .mqtt-action-content {
      background: #1e1e1e; width: 80%; max-width: 800px; border-radius: 8px; padding: 20px;
      color: #fff; font-family: monospace; position: relative;
    }
    .mqtt-console {
      background: #000; color: #0f0; padding: 10px; height: 300px; overflow-y: auto;
      border-radius: 4px; margin-top: 10px; border: 1px solid #333; white-space: pre-wrap;
    }
    .mqtt-editor {
      width: 100%; height: 200px; background: #000; color: #0f0; font-family: monospace;
      padding: 10px; border: 1px solid #333; border-radius: 4px; margin-top: 10px;
    }
    .broker-input {
      background: #333; color: #fff; border: 1px solid #555; padding: 5px;
      border-radius: 4px; width: 250px; margin-left: 15px; font-family: monospace;
    }

    /* System Metrics Dashboard */
    @keyframes flashRedOverlay {
      0% { background: rgba(0,0,0,0.8); }
      50% { background: rgba(255,0,0,0.5); }
      100% { background: rgba(0,0,0,0.8); }
    }
    .alarm-flash-screen {
      animation: flashRedOverlay 1s infinite !important;
    }
    #sys-metrics-modal {
      display: none; position: fixed; top: 0; left: 0; width: 100%; height: 100%;
      background: rgba(0,0,0,0.8); z-index: 4000; justify-content: center; align-items: center;
    }
    .metrics-content {
      background: rgba(255, 255, 255, 0.95);
      backdrop-filter: blur(20px);
      width: 100%; height: 100%; border-radius: 0;
      padding: 20px; box-sizing: border-box;
      display: flex; flex-direction: column;
    }
    .metrics-header {
      display: flex; justify-content: space-between; align-items: center;
      border-bottom: 2px solid #eaeaea; padding-bottom: 15px; margin-bottom: 20px;
    }
    .metrics-header h3 { margin: 0; font-size: 1.5rem; color: #2c3e50; }
    .metrics-close { color: #888; cursor: pointer; font-size: 2rem; line-height: 1; }
    .metrics-close:hover { color: #333; }
    
    .metrics-tabs { display: flex; gap: 10px; margin-bottom: 20px; }
    .metrics-tab {
      padding: 8px 16px; border: none; border-radius: 6px; cursor: pointer;
      font-weight: 600; background: #eee; color: #555;
    }
    .metrics-tab:hover { background: #e0e0e0; }
    .metrics-tab.active { background: #4a90e2; color: white; }

    .cpu-threads-grid {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(80px, 1fr));
      gap: 10px;
      margin-top: 15px;
    }
    .cpu-chart-container {
      border: 1px solid #7eb4ea;
      background: #f7fbff;
      display: flex;
      flex-direction: column;
    }
    .cpu-chart-canvas {
      width: 100%;
      height: 50px;
      display: block;
      border-bottom: 1px solid #7eb4ea;
    }
    .cpu-chart-label {
      text-align: center;
      font-size: 0.65rem;
      color: #333;
      padding: 3px 0;
      background: #eef5fb;
    }

    .metrics-dashboard-grid {
      display: grid; 
      grid-template-columns: repeat(4, 1fr); 
      gap: 20px;
      overflow-y: auto; 
      padding-right: 10px;
      align-items: stretch;
    }
    @media (max-width: 1000px) {
      .metrics-tabs { flex-wrap: wrap; }
      .metrics-tab { flex: 1 1 40%; text-align: center; }
      .metrics-dashboard-grid { grid-template-columns: 1fr; }
      .metric-card.wide, .metric-card.half, .metric-card.three-quarter, .metric-card.quarter { grid-column: span 1; }
    }
    .metric-card {
      background: white; border-radius: 8px; padding: 15px;
      box-shadow: 0 2px 10px rgba(0,0,0,0.05); border: 1px solid #f0f0f0;
    }
    .metric-card.wide { grid-column: span 4; }
    .metric-card.three-quarter { grid-column: span 3; }
    .metric-card.half { grid-column: span 2; }
    .metric-card.quarter { grid-column: span 1; }
    .metric-title { font-size: 0.85rem; color: #888; text-transform: uppercase; letter-spacing: 0.5px; margin-bottom: 8px; }
    .metric-value { font-size: 1.8rem; font-weight: 700; color: #2c3e50; display: flex; align-items: baseline; gap: 5px;}
    .metric-unit { font-size: 1rem; color: #999; font-weight: normal; }
    
    .progress-bar-container {
      width: 100%; height: 8px; background: #eee; border-radius: 4px; margin-top: 10px; overflow: hidden;
    }
    .progress-bar { height: 100%; background: #2ecc71; transition: width 0.5s ease-out, background 0.3s; }
    
    .endpoint-table { width: 100%; border-collapse: collapse; font-size: 0.9rem; }
    .endpoint-table th, .endpoint-table td { padding: 10px; text-align: left; border-bottom: 1px solid #eee; }
    .endpoint-table th { color: #888; font-weight: 600; text-transform: uppercase; font-size: 0.8rem; }
    
    #metrics-raw-view {
      display: none; background: #1e1e1e; color: #d4d4d4; padding: 20px;
      border-radius: 8px; overflow: auto; height: 100%; font-family: monospace;
    }
    .json-key { color: #9cdcfe; }
    .json-string { color: #ce9178; }
    .json-number { color: #b5cea8; }
    .json-boolean { color: #569cd6; }

    /* Latency Profiler */
    #metrics-profiler-view {
      display: none; background: #fff; padding: 20px; border-radius: 8px;
      overflow-y: auto; height: 100%; border: 1px solid #eaeaea;
    }
    .profiler-input-group { display: flex; gap: 10px; margin-bottom: 20px; }
    .profiler-input { flex: 1; padding: 10px; border: 1px solid #ccc; border-radius: 6px; font-size: 1rem; font-family: monospace; }
    .profiler-btn { background: #8e44ad; color: white; padding: 10px 20px; border: none; border-radius: 6px; cursor: pointer; font-weight: bold; }
    .profiler-btn:hover { background: #732d91; }
    
    .latency-bar-container {
      width: 100%; height: 30px; background: #eee; border-radius: 6px; overflow: hidden;
      display: flex; margin-bottom: 20px; border: 1px solid #ddd;
    }
    .latency-segment { height: 100%; display: flex; align-items: center; justify-content: center; color: white; font-size: 0.75rem; font-weight: bold; overflow: hidden; white-space: nowrap; transition: width 0.3s ease; }
    .latency-redis { background: #3498db; }
    .latency-db { background: #e67e22; }
    .latency-app { background: #95a5a6; }
    
    .latency-stats-grid { display: grid; grid-template-columns: repeat(4, 1fr); gap: 15px; }
    .latency-stat { background: #f9f9f9; padding: 15px; border-radius: 6px; text-align: center; border: 1px solid #eee; }
    .latency-val { font-size: 1.5rem; font-weight: bold; color: #2c3e50; }

    /* Live Server Logs */
    #live-logs-modal {
      display: none; position: fixed; top: 0; left: 0; width: 100%; height: 100%;
      background: rgba(0,0,0,0.8); z-index: 4000; justify-content: center; align-items: center;
    }
    .logs-content {
      background: #1e1e1e; width: 90%; max-width: 1400px; height: 85vh; border-radius: 12px;
      padding: 0; box-shadow: 0 10px 40px rgba(0,0,0,0.5);
      display: flex; flex-direction: column; overflow: hidden;
    }
    .logs-header {
      background: #252526; padding: 10px 20px; display: flex; justify-content: space-between; align-items: center;
      border-bottom: 1px solid #333; color: #fff;
    }
    .logs-controls { display: flex; align-items: center; gap: 15px; }
    .logs-search {
      background: #3c3c3c; color: #fff; border: 1px solid #555; padding: 5px 10px;
      border-radius: 4px; width: 250px; outline: none;
    }
    .logs-search:focus { border-color: #007acc; }
    .logs-status { display: flex; align-items: center; gap: 8px; font-size: 0.9rem; }
    .logs-status-dot { width: 10px; height: 10px; border-radius: 50%; background: #2ecc71; box-shadow: 0 0 8px #2ecc71; }
    .logs-status-dot.paused { background: #f39c12; box-shadow: 0 0 8px #f39c12; }
    .logs-body {
      flex: 1; padding: 15px; overflow-y: auto; background: #1e1e1e;
      color: #d4d4d4; font-family: monospace; font-size: 0.9rem; line-height: 1.4;
      white-space: pre-wrap; word-wrap: break-word;
    }
    .log-line { margin: 0; border-bottom: 1px solid rgba(255,255,255,0.05); }
    .log-line:hover { background: rgba(255,255,255,0.02); }
    .log-line.hidden { display: none; }
  </style>
</head>
<body id="swagger-body">
  <div class="top-nav">
    <div class="nav-brand">
      <img src="/logo.png" alt="GO-DUCK Logo" style="height: 32px; width: auto;" onerror="this.style.display='none'" />
      <div style="display: flex; flex-direction: column; line-height: 1.2;">
        <div style="display: flex; align-items: center; gap: 8px;">
          <span>go-duck-hybrid-test API Explorer</span>
          ENV_BADGE_PLACEHOLDER
        </div>
        <span class="nav-brand-meta">GO-DUCK v2.22.15 • Generated: Dec 1, 2026, 08:48 PM</span>
      </div>
    </div>
    <div class="nav-controls">
      <div style="display: flex; align-items: center; gap: 5px; background: rgba(255,255,255,0.05); border: 1px solid #334155; padding: 4px 8px; border-radius: 6px; margin-right: 4px;">
        <select id="swag-service-select" style="background: #1e293b; color: white; border: 1px solid #334155; border-radius: 4px; padding: 4px 8px; font-size: 0.8rem; cursor: pointer; display: none;">
          <option value="">Select Service...</option>
        </select>
        <a href="/fleet" class="btn" style="background: #4f46e5; text-decoration: none;" title="Manage Fleet Registry">Manage Fleet</a>
      </div>
      <div class="status-indicator">
        <div class="dot" id="auth-dot"></div>
        <span id="auth-status">Unauthenticated</span>
      </div>
      <input type="text" id="tenant-input" class="tenant-input" placeholder="X-Tenant-ID" value="" title="Multi-tenant DB Target" />
      <button id="login-btn" class="btn btn-login">Login with Keycloak</button>
      <button id="logout-btn" class="btn btn-logout">Logout</button>
      <button id="mqtt-btn" class="btn" style="background: #475569;">MQTT Topics</button>
      <button id="sys-metrics-btn" class="btn" style="background: #7c3aed;">System Metrics</button>
      <button id="compact-widget-btn" class="btn" style="background: #059669;" title="Open Mission Control Grid">Mission Control</button>
      <button id="live-logs-btn" class="btn" style="background: #d97706;" title="Stream Server Console Logs">Live Logs</button>
    </div>
  </div>

  <div id="swagger-ui"></div>
  
  <div id="mqtt-modal">
    <div class="mqtt-content">
      <div class="mqtt-header">
        <div>
          <h2 style="margin: 0; color: white; font-weight: 600;">MQTT Topics Dictionary</h2>
          <p style="margin: 5px 0 0 0; color: #94a3b8; font-size: 0.9rem;">Real-time event streams and messaging topics</p>
        </div>
        <div style="display: flex; align-items: center; gap: 20px;">
          <div class="mqtt-dl-group">
            <button class="mqtt-dl primary" id="mqtt-dl-json-btn">Download JSON (Strict)</button>
            <button class="mqtt-dl" id="mqtt-dl-json5-btn">Download JSON5 (With Comments)</button>
          </div>
          <span class="mqtt-close" id="mqtt-close">&times;</span>
        </div>
      </div>
      <div class="mqtt-table-container">
        <table class="mqtt-table">
          <thead>
            <tr>
              <th style="width: 35%;">Topic</th>
              <th style="width: 50%;">Purpose / Description</th>
              <th style="width: 15%;">Actions</th>
            </tr>
          </thead>
          <tbody id="mqtt-viewer">
            <!-- Topics rendered here -->
          </tbody>
        </table>
      </div>
    </div>
  </div>

  <div id="mqtt-action-modal">
    <div class="mqtt-action-content">
      <div style="display: flex; justify-content: space-between; border-bottom: 1px solid #333; padding-bottom: 10px;">
        <div>
          <h3 style="margin: 0; display: inline-block;"><span id="action-title">SUBSCRIBE</span>: <span id="action-topic" style="color: #3498db;"></span></h3>
          <input type="text" id="broker-url" class="broker-input" value="ws://localhost:9001/mqtt" title="Broker WS URL" style="margin-left:10px;"/>
          <input type="text" id="broker-user" class="broker-input" value="WS_USER_PLACEHOLDER" placeholder="Username" title="Broker WS Username" style="margin-left:5px; width: 80px;" />
          <input type="password" id="broker-pass" class="broker-input" value="WS_PASS_PLACEHOLDER" placeholder="Password" title="Broker WS Password" style="margin-left:5px; width: 80px;" />
          <span id="broker-status" style="margin-left: 10px; font-size: 0.9rem; color: #f39c12;">Disconnected</span>
        </div>
        <span class="mqtt-close" id="mqtt-action-close">&times;</span>
      </div>
      
      <!-- Subscribe View -->
      <div id="view-subscribe" style="display: none;">
        <div class="mqtt-console" id="mqtt-console">Waiting for messages...\n</div>
      </div>
      
      <!-- Publish View -->
      <div id="view-publish" style="display: none;">
        <textarea id="mqtt-payload" class="mqtt-editor">{\n  "example": "payload"\n}</textarea>
        <button id="mqtt-publish-btn" class="btn" style="background: #e74c3c; color: white; margin-top: 15px; width: 100%;">PUBLISH PAYLOAD</button>
      </div>
    </div>
  </div>

  <div id="sys-metrics-modal">
    <div class="metrics-content">
      <div class="metrics-header">
        <h3>System Metrics Dashboard</h3>
        <span class="metrics-close" id="sys-metrics-close">&times;</span>
      </div>
      
      <div class="metrics-tabs">
        <button class="metrics-tab active" id="tab-dashboard">Dashboard</button>
        <button class="metrics-tab" id="tab-profiler">Latency Profiler</button>
        <button class="metrics-tab" id="tab-raw">Raw JSON</button>
      </div>

      <div id="metrics-dashboard-view" class="metrics-dashboard-grid">
        <!-- CPU Card -->
        <div class="metric-card three-quarter">
          <div class="metric-title" style="display:flex; justify-content: space-between;">
            <span id="m-cpu-title">Process CPU</span>
            <span id="m-cpu-badge" style="font-size: 0.8rem; background:#e74c3c; color:white; padding:2px 6px; border-radius:4px; display:none;">Pod Quota</span>
          </div>
          <div class="metric-value"><span id="m-cpu">0.00</span><span class="metric-unit">%</span></div>
          <div class="progress-bar-container"><div id="p-cpu" class="progress-bar" style="width: 0%"></div></div>
          <div id="cpu-threads-grid" class="cpu-threads-grid"></div>
        </div>

        <!-- Right Metrics Column -->
        <div class="metric-card quarter" style="background: transparent; box-shadow: none; border: none; padding: 0; display: flex; flex-direction: column; gap: 20px;">
          <!-- Memory Card -->
          <div class="metric-card" style="flex: 1;">
            <div class="metric-title" style="display:flex; justify-content: space-between;">
               <span>Heap Alloc</span>
               <span style="font-size: 0.8rem; color: #888; font-weight: normal;">OS: <span id="m-sys">0</span> MB</span>
            </div>
            <div class="metric-value"><span id="m-heap">0</span><span class="metric-unit">MB</span></div>
            <div class="progress-bar-container"><div id="p-heap" class="progress-bar" style="width: 0%"></div></div>
          </div>
          <!-- Goroutines Card -->
          <div class="metric-card" style="flex: 1;">
            <div class="metric-title">Goroutines</div>
            <div class="metric-value"><span id="m-goroutines">0</span></div>
          </div>
          <!-- Uptime Card -->
          <div class="metric-card" style="flex: 1;">
            <div class="metric-title">Uptime</div>
            <div class="metric-value" style="font-size: 1.2rem; margin-top: 5px;"><span id="m-uptime">-</span></div>
          </div>
        </div>
        
        <!-- GC Card -->
        <div class="metric-card half">
          <div class="metric-title">Garbage Collection</div>
          <div style="display: flex; justify-content: space-around; margin-top: 15px;">
            <div style="text-align: center;">
              <div class="metric-value" style="justify-content: center;"><span id="m-gc-count">0</span></div>
              <div style="font-size: 0.8rem; color: #888;">Total Runs</div>
            </div>
            <div style="text-align: center;">
              <div class="metric-value" style="justify-content: center;"><span id="m-gc-pause">0</span><span class="metric-unit">ms</span></div>
              <div style="font-size: 0.8rem; color: #888;">Total Pause Time</div>
            </div>
          </div>
        </div>
        
        <!-- HTTP Traffic Statuses -->
        <div class="metric-card half">
          <div class="metric-title">HTTP Traffic</div>
          <div style="display: flex; justify-content: space-around; margin-top: 15px;">
            <div style="text-align: center;">
              <div class="metric-value" style="justify-content: center; color: #2ecc71;"><span id="m-http-ok">0</span></div>
              <div style="font-size: 0.8rem; color: #888;">200 OK</div>
            </div>
            <div style="text-align: center;">
              <div class="metric-value" style="justify-content: center; color: #e74c3c;"><span id="m-http-fail">0</span></div>
              <div style="font-size: 0.8rem; color: #888;">Failed Calls (400+)</div>
            </div>
          </div>
        </div>

        <!-- Redis Cache Card -->
        <div class="metric-card half" id="card-redis">
          <div class="metric-title" style="display:flex; justify-content: space-between;">
            <span>Redis Cache Status</span>
            <span id="m-redis-badge" style="font-size: 0.8rem; background:#7f8c8d; color:white; padding:2px 6px; border-radius:4px;">Checking</span>
          </div>
          <div style="display: flex; justify-content: space-around; margin-top: 15px;">
            <div style="text-align: center;">
              <div class="metric-value" style="justify-content: center;"><span id="m-redis-status">Unknown</span></div>
              <div style="font-size: 0.8rem; color: #888;">Connection</div>
            </div>
            <div style="text-align: center;">
              <div class="metric-value" style="justify-content: center;"><span id="m-redis-mem">N/A</span></div>
              <div style="font-size: 0.8rem; color: #888;">Memory Used</div>
            </div>
            <div style="text-align: center;">
              <div class="metric-value" style="justify-content: center;"><span id="m-redis-ver">N/A</span></div>
              <div style="font-size: 0.8rem; color: #888;">Version</div>
            </div>
          </div>
        </div>

        <!-- Cache Performance Card -->
        <div class="metric-card half">
          <div class="metric-title" style="display:flex; justify-content: space-between;">
            <span>Cache Hit Ratio</span>
            <span id="m-cache-ratio-badge" style="font-size: 0.8rem; background:#3498db; color:white; padding:2px 6px; border-radius:4px;">0%</span>
          </div>
          <div style="display: flex; justify-content: space-around; margin-top: 15px;">
            <div style="text-align: center;">
              <div class="metric-value" style="justify-content: center; color: #2ecc71;"><span id="m-cache-hits">0</span></div>
              <div style="font-size: 0.8rem; color: #888;">Hits</div>
            </div>
            <div style="text-align: center;">
              <div class="metric-value" style="justify-content: center; color: #e74c3c;"><span id="m-cache-misses">0</span></div>
              <div style="font-size: 0.8rem; color: #888;">Misses</div>
            </div>
          </div>
          <div class="progress-bar-container"><div id="p-cache-ratio" class="progress-bar" style="width: 0%; background: #3498db;"></div></div>
        </div>

        <!-- System Resources Card -->
        <div class="metric-card half">
          <div class="metric-title">System Resources</div>
          <div style="display: flex; justify-content: space-around; margin-top: 15px;">
            <div style="text-align: center;">
              <div class="metric-value" style="justify-content: center;"><span id="m-files-open">0</span></div>
              <div style="font-size: 0.8rem; color: #888;">Open Files</div>
            </div>
            <div style="text-align: center;">
              <div class="metric-value" style="justify-content: center;"><span id="m-cpu-cores">0</span></div>
              <div style="font-size: 0.8rem; color: #888;">CPU Cores</div>
            </div>
          </div>
        </div>

        <!-- Endpoints Table -->
        <div class="metric-card wide">
          <div class="metric-title">API Endpoints Performance</div>
          <table class="endpoint-table">
            <thead>
              <tr>
                <th>Endpoint</th>
                <th>Hits</th>
                <th>Mean Latency</th>
                <th>Max Latency</th>
              </tr>
            </thead>
            <tbody id="m-endpoints-body">
              <tr><td colspan="4" style="text-align: center; color: #888;">No data available</td></tr>
            </tbody>
          </table>
        </div>
      </div>

      <div id="metrics-profiler-view">
        <h4 style="margin-top: 0;">Trace API Request Latency</h4>
        <div class="profiler-input-group">
          <select id="profiler-method" style="padding: 10px; border-radius: 6px; border: 1px solid #ccc; background: #f9f9f9;">
            <option value="GET">GET</option>
            <option value="POST">POST</option>
            <option value="PUT">PUT</option>
            <option value="PATCH">PATCH</option>
            <option value="DELETE">DELETE</option>
          </select>
          <input type="text" id="profiler-url" class="profiler-input" placeholder="e.g. /api/users/1" value="/api/" />
          <button id="profiler-fire-btn" class="profiler-btn">Fire Trace Request</button>
        </div>
        
        <div id="profiler-results" style="display: none;">
          <h5 style="color: #555; margin-bottom: 10px;">TTFB Composition (Server-Timing)</h5>
          <div class="latency-bar-container">
            <div id="bar-redis" class="latency-segment latency-redis" style="width: 0%"></div>
            <div id="bar-db" class="latency-segment latency-db" style="width: 0%"></div>
            <div id="bar-app" class="latency-segment latency-app" style="width: 0%"></div>
          </div>
          
          <div class="latency-stats-grid">
            <div class="latency-stat">
              <div style="font-size: 0.8rem; color: #888;">⚡ Redis Cache Time</div>
              <div class="latency-val" id="val-redis">0ms</div>
            </div>
            <div class="latency-stat">
              <div style="font-size: 0.8rem; color: #888;">🗄️ Database Query Time</div>
              <div class="latency-val" id="val-db">0ms</div>
            </div>
            <div class="latency-stat">
              <div style="font-size: 0.8rem; color: #888;">⚙️ Application Overhead</div>
              <div class="latency-val" id="val-app">0ms</div>
            </div>
            <div class="latency-stat" style="background: #eef7f0; border-color: #d4edda;">
              <div style="font-size: 0.8rem; color: #155724;">⏱️ Total TTFB</div>
              <div class="latency-val" id="val-total" style="color: #28a745;">0ms</div>
            </div>
          </div>
        </div>
      </div>

      <pre id="metrics-raw-view"></pre>
    </div>
  </div>

  <div id="live-logs-modal">
    <div class="logs-content">
      <div class="logs-header">
        <div style="display: flex; align-items: center; gap: 15px;">
          <h3 style="margin: 0; font-size: 1.2rem; display: flex; align-items: center; gap: 10px;">
            <svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><polyline points="4 17 10 11 4 5"></polyline><line x1="12" y1="19" x2="20" y2="19"></line></svg>
            Server Terminal
          </h3>
          <div class="logs-status">
            <div class="logs-status-dot" id="log-status-dot"></div>
            <span id="log-status-text">Streaming (Space to Pause)</span>
          </div>
        </div>
        <div class="logs-controls">
          <input type="text" id="log-search" class="logs-search" placeholder="Filter logs (Ctrl+F behavior)..." />
          <span class="metrics-close" id="live-logs-close" style="color: #fff; margin-left: 10px;">&times;</span>
        </div>
      </div>
      <div class="logs-body" id="log-console-body">
        <div style="color: #555;">Connecting to live log stream...</div>
      </div>
    </div>
  </div>

  <script src="https://cdnjs.cloudflare.com/ajax/libs/swagger-ui/4.15.5/swagger-ui-bundle.js"></script>
  <script src="https://cdnjs.cloudflare.com/ajax/libs/swagger-ui/4.15.5/swagger-ui-standalone-preset.js"></script>
  <script>
    const KEYCLOAK_URL = 'KEYCLOAK_URL_PLACEHOLDER';
    const KEYCLOAK_REALM = 'KEYCLOAK_REALM_PLACEHOLDER';
    const KEYCLOAK_CLIENT = 'KEYCLOAK_CLIENT_PLACEHOLDER';

    const CaseInsensitiveFilterPlugin = function (system) {
      return {
        fn: {
          opsFilter: (taggedOps, phrase) => {
            return taggedOps.filter((tagObj, tag) => {
              return tag.toLowerCase().indexOf(phrase.toLowerCase()) !== -1;
            });
          }
        }
      };
    };

    let keycloak = null;

    function updateUI(authenticated) {
      if (authenticated) {
        document.getElementById('login-btn').style.display = 'none';
        document.getElementById('logout-btn').style.display = 'block';
        document.getElementById('auth-dot').classList.add('active');
        document.getElementById('auth-status').innerText = 'Authenticated (' + (keycloak.tokenParsed?.preferred_username || 'User') + ')';
      } else {
        document.getElementById('login-btn').style.display = 'block';
        document.getElementById('logout-btn').style.display = 'none';
        document.getElementById('auth-dot').classList.remove('active');
        document.getElementById('auth-status').innerText = 'Unauthenticated';
      }
    }

    window.onload = function() {
      // Initialize Keycloak
      keycloak = new Keycloak({
        url: KEYCLOAK_URL,
        realm: KEYCLOAK_REALM,
        clientId: KEYCLOAK_CLIENT
      });

      document.getElementById('login-btn').onclick = () => keycloak.login();
      document.getElementById('logout-btn').onclick = () => keycloak.logout();

      // Determine the Swagger spec URL dynamically based on current path
      let docUrl = "/v3/api-docs";
      if (window.location.pathname.endsWith("/swagger")) {
        docUrl = window.location.pathname.replace(/\/swagger$/, "/v3/api-docs");
      }

      keycloak.init({ onLoad: 'check-sso', checkLoginIframe: false }).then(authenticated => {
        updateUI(authenticated);

        document.getElementById('login-btn').onclick = () => keycloak.login();
        document.getElementById('logout-btn').onclick = () => keycloak.logout();

        if (authenticated) {
          // Auto-refresh token logic
          setInterval(() => {
            keycloak.updateToken(70).then(refreshed => {
              if (refreshed) {
                console.log('Token refreshed automatically');
              }
            }).catch(() => {
              console.error('Failed to refresh token');
              updateUI(false);
            });
          }, 60000); // Check every minute
        }

        // 4. Initialize Swagger UI
        const ui = SwaggerUIBundle({
          url: docUrl,
          dom_id: '#swagger-ui',
          deepLinking: true,
          presets: [
            SwaggerUIBundle.presets.apis
          ],
          plugins: [
            CaseInsensitiveFilterPlugin
          ],
          layout: "BaseLayout",
          filter: true,
          requestInterceptor: (req) => {
            if (keycloak && keycloak.token) {
              req.headers['Authorization'] = 'Bearer ' + keycloak.token;
            }
            const tenantId = document.getElementById('tenant-input').value;
            if (tenantId) {
              req.headers['X-Tenant-ID'] = tenantId;
            }
            return req;
          }
        });
      }).catch(err => {
        console.error("Keycloak initialization failed", err);
        document.getElementById('auth-status').innerText = 'Keycloak init failed';
        
        // Still load swagger without auth interceptor
        window.ui = SwaggerUIBundle({
          url: docUrl,
          dom_id: '#swagger-ui',
          deepLinking: true,
          presets: [
            SwaggerUIBundle.presets.apis
          ],
          plugins: [
            CaseInsensitiveFilterPlugin
          ],
          layout: "BaseLayout",
          filter: true
        });
      });

      // MQTT Viewer Logic
      const mqttModal = document.getElementById('mqtt-modal');
      const actionModal = document.getElementById('mqtt-action-modal');
      const actionTitle = document.getElementById('action-title');
      const actionTopic = document.getElementById('action-topic');
      const viewSub = document.getElementById('view-subscribe');
      const viewPub = document.getElementById('view-publish');
      const brokerInput = document.getElementById('broker-url');
      const brokerUser = document.getElementById('broker-user');
      const brokerPass = document.getElementById('broker-pass');
      const brokerStatus = document.getElementById('broker-status');
      const mqttConsole = document.getElementById('mqtt-console');
      const payloadEditor = document.getElementById('mqtt-payload');
      
      let rawJson5 = '';
      let mqttClient = null;
      let currentTopic = '';
      
      // Open Action Modal Logic (Global so inline onClick can call it)
      window.openMqttAction = function(topic, action) {
        currentTopic = topic;
        actionTitle.innerText = action;
        actionTopic.innerText = topic;
        
        if (action === 'SEND') {
          viewSub.style.display = 'none';
          viewPub.style.display = 'block';
        } else {
          viewSub.style.display = 'block';
          viewPub.style.display = 'none';
          mqttConsole.innerHTML = 'Waiting for messages on ' + topic + '...\\n';
        }
        
        actionModal.style.display = 'flex';
      };
      
      document.getElementById('mqtt-action-close').onclick = () => {
        if (mqttClient) { mqttClient.end(); mqttClient = null; }
        brokerStatus.innerText = 'Disconnected';
        brokerStatus.style.color = '#f39c12';
        actionModal.style.display = 'none';
      };

      // Metrics Dashboard Logic
      const sysMetricsModal = document.getElementById('sys-metrics-modal');
      let metricsInterval = null;
      let cpuThreadHistory = {};
      const MAX_HISTORY_POINTS = 20;

      // Audio Alarm Logic
      const audioCtx = new (window.AudioContext || window.webkitAudioContext)();
      function playAlarm() {
        if(audioCtx.state === 'suspended') audioCtx.resume();
        const oscillator = audioCtx.createOscillator();
        const gainNode = audioCtx.createGain();
        oscillator.type = 'square';
        oscillator.frequency.setValueAtTime(880, audioCtx.currentTime); // 880 Hz
        oscillator.frequency.exponentialRampToValueAtTime(440, audioCtx.currentTime + 0.3); 
        gainNode.gain.setValueAtTime(0.1, audioCtx.currentTime);
        gainNode.gain.exponentialRampToValueAtTime(0.001, audioCtx.currentTime + 0.3);
        oscillator.connect(gainNode);
        gainNode.connect(audioCtx.destination);
        oscillator.start();
        oscillator.stop(audioCtx.currentTime + 0.3);
      }

      function syntaxHighlight(json) {
        if (typeof json != 'string') {
           json = JSON.stringify(json, undefined, 2);
        }
        json = json.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
        return json.replace(/("(\\u[a-zA-Z0-9]{4}|\\[^u]|[^\\"])*"(\s*:)?|\b(true|false|null)\b|-?\d+(?:\.\d*)?(?:[eE][+\-]?\d+)?)/g, function (match) {
            var cls = 'json-number';
            if (/^"/.test(match)) {
                if (/:$/.test(match)) {
                    cls = 'json-key';
                } else {
                    cls = 'json-string';
                }
            } else if (/true|false/.test(match)) {
                cls = 'json-boolean';
            } else if (/null/.test(match)) {
                cls = 'json-null';
            }
            return '<span class="' + cls + '">' + match + '</span>';
        });
      }

      function updateProgressBar(id, value, max) {
        const el = document.getElementById(id);
        let pct = (value / max) * 100;
        if (pct > 100) pct = 100;
        el.style.width = pct + "%";
        if (pct > 85) el.style.background = '#e74c3c';
        else if (pct > 60) el.style.background = '#f1c40f';
        else el.style.background = '#2ecc71';
      }

      function fetchMetrics() {
        const headers = {};
        if (keycloak && keycloak.token) {
          headers['Authorization'] = 'Bearer ' + keycloak.token;
        }
        const tenantId = document.getElementById('tenant-input').value;
        if (tenantId) headers['X-Tenant-ID'] = tenantId;

        fetch('/api/system/metrics', { headers })
          .then(res => {
            if (!res.ok) throw new Error('Status ' + res.status);
            return res.json();
          })
          .then(data => {
            // Update Dashboard UI
            const sys = data.system;

            if (sys.is_pod_cpu_limited) {
              document.getElementById('m-cpu-title').innerText = "Pod CPU Quota";
              document.getElementById('m-cpu-badge').style.display = 'inline-block';
              document.getElementById('m-cpu').innerText = sys.pod_cpu_limit_pct.toFixed(2);
              updateProgressBar('p-cpu', sys.pod_cpu_limit_pct, 100);
            } else {
              document.getElementById('m-cpu-title').innerText = "Process CPU";
              document.getElementById('m-cpu-badge').style.display = 'none';
              document.getElementById('m-cpu').innerText = sys.process_cpu_usage.toFixed(2);
              updateProgressBar('p-cpu', sys.process_cpu_usage, 100);
            }

            const threadsGrid = document.getElementById('cpu-threads-grid');
            if (threadsGrid && sys.cpu_threads_usage) {
              if (threadsGrid.children.length !== sys.cpu_threads_usage.length) {
                let html = '';
                sys.cpu_threads_usage.forEach((val, idx) => {
                  html += '<div class="cpu-chart-container" title="Core ' + idx + '">' +
                             '<canvas id="t-cpu-canvas-' + idx + '" class="cpu-chart-canvas"></canvas>' +
                             '<div id="t-cpu-label-' + idx + '" class="cpu-chart-label">T' + idx + ': 0%</div>' +
                           '</div>';
                });
                threadsGrid.innerHTML = html;
                
                // Set internal canvas resolution to match computed CSS size for crisp rendering
                sys.cpu_threads_usage.forEach((val, idx) => {
                  const canvas = document.getElementById('t-cpu-canvas-' + idx);
                  if (canvas) {
                    canvas.width = canvas.offsetWidth;
                    canvas.height = canvas.offsetHeight;
                    cpuThreadHistory[idx] = new Array(MAX_HISTORY_POINTS).fill(0);
                  }
                });
              }
              
              sys.cpu_threads_usage.forEach((val, idx) => {
                // Update History Array
                if (!cpuThreadHistory[idx]) {
                   cpuThreadHistory[idx] = new Array(MAX_HISTORY_POINTS).fill(0);
                }
                cpuThreadHistory[idx].push(val);
                if (cpuThreadHistory[idx].length > MAX_HISTORY_POINTS) {
                   cpuThreadHistory[idx].shift();
                }

                // Render Text Label
                const label = document.getElementById('t-cpu-label-' + idx);
                if (label) {
                  label.innerText = 'T' + idx + ': ' + val.toFixed(0) + '%';
                }
                
                // Render Canvas Sparkline
                const canvas = document.getElementById('t-cpu-canvas-' + idx);
                if (canvas) {
                  const ctx = canvas.getContext('2d');
                  const width = canvas.width;
                  const height = canvas.height;
                  const history = cpuThreadHistory[idx];
                  
                  ctx.clearRect(0, 0, width, height);
                  
                  // Draw light grid lines like Task Manager
                  ctx.strokeStyle = '#cce3f9';
                  ctx.lineWidth = 1;
                  ctx.beginPath();
                  for(let i=1; i<4; i++) {
                     ctx.moveTo(0, height * (i/4));
                     ctx.lineTo(width, height * (i/4));
                  }
                  for(let i=1; i<5; i++) {
                     ctx.moveTo(width * (i/5), 0);
                     ctx.lineTo(width * (i/5), height);
                  }
                  ctx.stroke();

                  // Draw Data Line
                  ctx.beginPath();
                  ctx.strokeStyle = '#1a73e8';
                  ctx.lineWidth = 1.5;
                  
                  const step = width / (MAX_HISTORY_POINTS - 1);
                  history.forEach((point, pIdx) => {
                     const x = pIdx * step;
                     const y = height - (point / 100) * height;
                     if (pIdx === 0) ctx.moveTo(x, y);
                     else ctx.lineTo(x, y);
                  });
                  ctx.stroke();
                  
                  // Draw Fill Underneath
                  ctx.lineTo(width, height);
                  ctx.lineTo(0, height);
                  ctx.fillStyle = 'rgba(26, 115, 232, 0.2)';
                  ctx.fill();
                }
              });
            }

            document.getElementById('m-heap').innerText = sys.heap_alloc_mb;
            document.getElementById('m-sys').innerText = sys.total_mem_mb;
            updateProgressBar('p-heap', sys.heap_alloc_mb, sys.total_mem_mb > 0 ? sys.total_mem_mb : 1024);

            document.getElementById('m-goroutines').innerText = sys.goroutines;
            document.getElementById('m-uptime').innerText = sys.uptime;
            document.getElementById('m-gc-count').innerText = sys.num_gc;
            document.getElementById('m-gc-pause').innerText = sys.gc_pause_total_ms;

            document.getElementById('m-http-ok').innerText = data.status_codes['200'] ? data.status_codes['200'].count : 0;
            document.getElementById('m-http-fail').innerText = data.failed_calls;

            // Update Redis Status UI
            const cacheType = sys.cache_type || 'Redis';
            const cacheTitleElement = document.querySelector('#card-redis .metric-title span:first-child');
            if (cacheTitleElement) {
              cacheTitleElement.innerText = cacheType + ' Cache Status';
            }

            const redisStatus = sys.redis_status || 'Disabled';
            document.getElementById('m-redis-status').innerText = redisStatus;
            document.getElementById('m-redis-mem').innerText = sys.redis_memory_used || 'N/A';
            document.getElementById('m-redis-ver').innerText = sys.redis_version || 'N/A';
            
            const redisBadge = document.getElementById('m-redis-badge');
            if (redisBadge) {
              redisBadge.innerText = redisStatus;
              if (redisStatus === 'Connected') {
                redisBadge.style.background = '#2ecc71';
              } else if (redisStatus === 'Disconnected') {
                redisBadge.style.background = '#e74c3c';
              } else {
                redisBadge.style.background = '#7f8c8d';
              }
            }

            // Update Cache Performance UI
            const cacheHits = sys.cache_hits || 0;
            const cacheMisses = sys.cache_misses || 0;
            const totalCacheReqs = cacheHits + cacheMisses;
            let hitRatio = 0;
            if (totalCacheReqs > 0) {
              hitRatio = (cacheHits / totalCacheReqs) * 100;
            }
            
            document.getElementById('m-cache-hits').innerText = cacheHits;
            document.getElementById('m-cache-misses').innerText = cacheMisses;
            
            const cacheRatioBadge = document.getElementById('m-cache-ratio-badge');
            if (cacheRatioBadge) {
              cacheRatioBadge.innerText = hitRatio.toFixed(1) + '%';
            }
            
            const pCacheRatio = document.getElementById('p-cache-ratio');
            if (pCacheRatio) {
              pCacheRatio.style.width = hitRatio + '%';
            }

            // Update System Resources UI
            document.getElementById('m-files-open').innerText = sys.process_files_open || 0;
            document.getElementById('m-cpu-cores').innerText = sys.system_cpu_count || 0;

            // Alarm Detection (Ceiling > 90%)
            let isAlarmState = false;
            let currentCpuVal = sys.is_pod_cpu_limited ? sys.pod_cpu_limit_pct : sys.process_cpu_usage;
            if (currentCpuVal > 90) isAlarmState = true;
            if (sys.total_mem_mb > 0 && (sys.heap_alloc_mb / sys.total_mem_mb) > 0.90) isAlarmState = true;

            const modalWrapper = document.getElementById('sys-metrics-modal');
            const modalContent = document.querySelector('.metrics-content');
            
            if (isAlarmState) {
              playAlarm();
              if(modalWrapper) modalWrapper.classList.add('alarm-flash-screen');
              if(modalContent) modalContent.style.boxShadow = '0 0 50px rgba(255, 0, 0, 0.6)';
            } else {
              if(modalWrapper) modalWrapper.classList.remove('alarm-flash-screen');
              if(modalContent) modalContent.style.boxShadow = '0 10px 40px rgba(0,0,0,0.2)';
            }

            // Endpoints Table
            const tbody = document.getElementById('m-endpoints-body');
            tbody.innerHTML = '';
            const endpoints = Object.entries(data.endpoints).sort((a, b) => b[1].count - a[1].count);
            if (endpoints.length === 0) {
              tbody.innerHTML = '<tr><td colspan="4" style="text-align: center; color: #888;">No data available</td></tr>';
            } else {
              endpoints.forEach(([path, stats]) => {
                tbody.innerHTML += '<tr>' +
                  '<td style="font-family: monospace; font-weight: bold;">' + path + '</td>' +
                  '<td>' + stats.count + '</td>' +
                  '<td>' + stats.mean_time_ms.toFixed(2) + ' ms</td>' +
                  '<td>' + stats.max_time_ms.toFixed(2) + ' ms</td>' +
                '</tr>';
              });
            }

            // Raw JSON View
            document.getElementById('metrics-raw-view').innerHTML = syntaxHighlight(data);
          })
          .catch(err => {
            console.error('Failed to fetch metrics', err);
          });
      }

      document.getElementById('sys-metrics-btn').onclick = () => {
        if (!keycloak.authenticated) {
          alert('Please login to view System Metrics');
          return;
        }
        sysMetricsModal.style.display = 'flex';
        fetchMetrics();
        metricsInterval = setInterval(fetchMetrics, 3000);
      };

      document.getElementById('sys-metrics-close').onclick = () => {
        sysMetricsModal.style.display = 'none';
        if (metricsInterval) {
          clearInterval(metricsInterval);
          metricsInterval = null;
        }
      };

      document.getElementById('tab-dashboard').onclick = (e) => {
        e.target.classList.add('active');
        document.getElementById('tab-raw').classList.remove('active');
        document.getElementById('tab-profiler').classList.remove('active');
        document.getElementById('metrics-dashboard-view').style.display = 'grid';
        document.getElementById('metrics-raw-view').style.display = 'none';
        document.getElementById('metrics-profiler-view').style.display = 'none';
      };

      document.getElementById('tab-raw').onclick = (e) => {
        e.target.classList.add('active');
        document.getElementById('tab-dashboard').classList.remove('active');
        document.getElementById('tab-profiler').classList.remove('active');
        document.getElementById('metrics-dashboard-view').style.display = 'none';
        document.getElementById('metrics-profiler-view').style.display = 'none';
        document.getElementById('metrics-raw-view').style.display = 'block';
      };

      document.getElementById('tab-profiler').onclick = (e) => {
        e.target.classList.add('active');
        document.getElementById('tab-dashboard').classList.remove('active');
        document.getElementById('tab-raw').classList.remove('active');
        document.getElementById('metrics-dashboard-view').style.display = 'none';
        document.getElementById('metrics-raw-view').style.display = 'none';
        document.getElementById('metrics-profiler-view').style.display = 'block';
      };

      document.getElementById('profiler-fire-btn').onclick = async () => {
        const url = document.getElementById('profiler-url').value;
        const method = document.getElementById('profiler-method').value;
        const btn = document.getElementById('profiler-fire-btn');
        const results = document.getElementById('profiler-results');
        
        btn.innerText = 'Testing...';
        btn.disabled = true;
        
        const headers = {};
        if (keycloak && keycloak.token) {
          headers['Authorization'] = 'Bearer ' + keycloak.token;
        }
        const tenantId = document.getElementById('tenant-input').value;
        if (tenantId) headers['X-Tenant-ID'] = tenantId;
        
        const startTime = performance.now();
        
        try {
          const res = await fetch(url, { method, headers });
          const totalMs = performance.now() - startTime;
          
          let redisMs = 0;
          let dbMs = 0;
          let appMs = totalMs;
          
          // Parse standard Server-Timing header
          const st = res.headers.get('Server-Timing');
          if (st) {
            const parts = st.split(',');
            parts.forEach(p => {
              const segs = p.split(';');
              if (segs.length > 1) {
                const name = segs[0].trim();
                const durStr = segs[1].trim().replace('dur=', '');
                const dur = parseFloat(durStr);
                if (!isNaN(dur)) {
                  if (name === 'redis' || name === 'valkey') redisMs = dur;
                  else if (name === 'db') dbMs = dur;
                  else if (name === 'app') appMs = dur;
                }
              }
            });
          }
          
          if (!st) {
             // If headers are missing, assume all time is app time
             appMs = totalMs;
          }

          // Visual calculations
          const totalRef = redisMs + dbMs + appMs;
          const redisPct = totalRef > 0 ? (redisMs / totalRef) * 100 : 0;
          const dbPct = totalRef > 0 ? (dbMs / totalRef) * 100 : 0;
          const appPct = totalRef > 0 ? (appMs / totalRef) * 100 : 100;
          
          document.getElementById('bar-redis').style.width = redisPct + '%';
          document.getElementById('bar-redis').innerText = redisPct > 5 ? redisMs.toFixed(1) + 'ms' : '';
          
          document.getElementById('bar-db').style.width = dbPct + '%';
          document.getElementById('bar-db').innerText = dbPct > 5 ? dbMs.toFixed(1) + 'ms' : '';
          
          document.getElementById('bar-app').style.width = appPct + '%';
          document.getElementById('bar-app').innerText = appPct > 5 ? appMs.toFixed(1) + 'ms' : '';
          
          document.getElementById('val-redis').innerText = redisMs.toFixed(2) + 'ms';
          document.getElementById('val-db').innerText = dbMs.toFixed(2) + 'ms';
          document.getElementById('val-app').innerText = appMs.toFixed(2) + 'ms';
          document.getElementById('val-total').innerText = totalMs.toFixed(2) + 'ms';
          
          results.style.display = 'block';
        } catch (e) {
          console.error('Profiler trace failed', e);
          alert('Trace Request Failed! See console.');
        } finally {
          btn.innerText = 'Fire Trace Request';
          btn.disabled = false;
        }
      };
      
      function connectMqtt() {
        if (mqttClient) {
          if (mqttClient.options.href === brokerInput.value && mqttClient.connected) {
             // Already connected to this broker, just subscribe if needed
             if (actionTitle.innerText === 'SUBSCRIBE') mqttClient.subscribe(currentTopic);
             return;
          }
          mqttClient.end();
        }
        
        brokerStatus.innerText = "Connecting...";
        brokerStatus.style.color = "#f39c12";
        
        try {
          let connectOpts = {};
          if (brokerUser.value) connectOpts.username = brokerUser.value;
          if (brokerPass.value) connectOpts.password = brokerPass.value;
          mqttClient = mqtt.connect(brokerInput.value, connectOpts);
        } catch(e) {
          brokerStatus.innerText = "Error: " + e.message;
          brokerStatus.style.color = "#e74c3c";
          return;
        }
        
        mqttClient.on('connect', () => {
          brokerStatus.innerText = "Connected";
          brokerStatus.style.color = "#2ecc71";
          if (actionTitle.innerText === 'SUBSCRIBE') {
            mqttClient.subscribe(currentTopic, (err) => {
              if(!err) mqttConsole.innerHTML += 'Subscribed to ' + currentTopic + '\\n';
            });
          }
        });
        
        mqttClient.on('message', (topic, message) => {
          if (topic === currentTopic) {
            const time = new Date().toLocaleTimeString();
            let msgStr = message.toString();
            try { msgStr = JSON.stringify(JSON.parse(msgStr), null, 2); } catch(e){}
            mqttConsole.innerHTML += '\\n<span style="color:#888">[' + time + ']</span>\\n' + msgStr + '\\n';
            mqttConsole.scrollTop = mqttConsole.scrollHeight;
          }
        });
        
        mqttClient.on('error', (err) => {
          brokerStatus.innerText = "Error";
          brokerStatus.style.color = "#e74c3c";
          console.error("MQTT Error:", err);
        });
      }
      
      brokerInput.addEventListener('change', connectMqtt);
      
      document.getElementById('mqtt-publish-btn').onclick = () => {
        if (!mqttClient || !mqttClient.connected) {
          alert("Broker not connected!");
          return;
        }
        const payload = payloadEditor.value;
        mqttClient.publish(currentTopic, payload, {}, (err) => {
          if (err) {
            alert("Failed to publish: " + err);
          } else {
            alert("Message published to " + currentTopic);
            actionModal.style.display = 'none';
          }
        });
      };
      
      document.getElementById('mqtt-action-close').onclick = () => {
        if (mqttClient && actionTitle.innerText === 'SUBSCRIBE') {
          mqttClient.unsubscribe(currentTopic);
        }
        actionModal.style.display = 'none';
      };
      
      document.getElementById('mqtt-btn').onclick = () => {
        fetch('/api/mqtt-topics')
          .then(res => {
            if (!res.ok) throw new Error("Status " + res.status);
            return res.text();
          })
          .then(text => {
            rawJson5 = text;
            
            // Basic JSON5 parsing (strip comments and trailing commas)
            let strictJsonStr = text
              .replace(/\/\*[\s\S]*?\*\//g, '') // Remove multi-line comments
              .replace(/\/\/.*/g, '')          // Remove single-line comments
              .replace(/,\s*}/g, '}')          // Remove trailing commas in objects
              .replace(/,\s*]/g, ']');         // Remove trailing commas in arrays
            
            let parsedObj = { topics: {} };
            try {
              parsedObj = JSON.parse(strictJsonStr);
            } catch (e) {
              console.warn("Could not parse JSON5 purely, fallback to raw regex extraction", e);
            }

            // If parsing failed, fallback to regex extraction
            let topicsMap = parsedObj.topics;
            if (!topicsMap || Object.keys(topicsMap).length === 0) {
              topicsMap = {};
              const regex = /"([^"]+)"\s*:\s*"([^"]+)"/g;
              let match;
              while ((match = regex.exec(text)) !== null) {
                if (match[1] !== 'topics') {
                  topicsMap[match[1]] = match[2];
                }
              }
            }

            let tableHtml = '';
            for (const [topic, description] of Object.entries(topicsMap)) {
              let actionHtml = '';
              if (topic.includes('/') && keycloak && keycloak.authenticated) {
                actionHtml = '<button class="mqtt-dl primary" style="padding: 6px 12px; font-size: 0.85rem;" onclick="openMqttAction(\'' + topic + '\', \'SUBSCRIBE\')">SUBSCRIBE</button>';
              } else if (!keycloak || !keycloak.authenticated) {
                actionHtml = '<span style="color: #64748b; font-size: 0.85rem; font-style: italic;">Requires Auth</span>';
              }
              
              tableHtml += '\n                <tr>\n                  <td class="topic-cell">' + topic + '</td>\n                  <td class="purpose-cell">' + description + '</td>\n                  <td>' + actionHtml + '</td>\n                </tr>\n              ';
            }

            if (!tableHtml) {
              tableHtml = '<tr><td colspan="3" style="text-align:center; color: #94a3b8;">No topics found or dictionary is empty.</td></tr>';
            }

            document.getElementById('mqtt-viewer').innerHTML = tableHtml;
            mqttModal.style.display = 'flex';
          }).catch(err => alert('Failed to fetch MQTT topics: ' + err));
      };

      document.getElementById('mqtt-close').onclick = () => mqttModal.style.display = 'none';
      
      // Download JSON5 (Raw)
      document.getElementById('mqtt-dl-json5-btn').onclick = () => {
        const blob = new Blob([rawJson5], { type: 'application/json5' });
        downloadBlob(blob, 'mqtt_topics.json5');
      };

      // Download Strict JSON
      document.getElementById('mqtt-dl-json-btn').onclick = () => {
        let strictJsonStr = rawJson5
          .replace(/\/\*[\s\S]*?\*\//g, '')
          .replace(/\/\/.*/g, '')
          .replace(/,\s*}/g, '}')
          .replace(/,\s*]/g, ']');
        
        // Try formatting it nicely
        try {
          const parsed = JSON.parse(strictJsonStr);
          strictJsonStr = JSON.stringify(parsed, null, 2);
        } catch (e) {
          // If it fails, just use the stripped string
        }
        
        const blob = new Blob([strictJsonStr], { type: 'application/json' });
        downloadBlob(blob, 'mqtt_topics.json');
      };

      function downloadBlob(blob, filename) {
        const url = URL.createObjectURL(blob);
        const a = document.createElement('a');
        a.href = url;
        a.download = filename;
        document.body.appendChild(a);
        a.click();
        document.body.removeChild(a);
        URL.revokeObjectURL(url);
      }

      // Live Logs Logic
      const liveLogsModal = document.getElementById('live-logs-modal');
      const logBody = document.getElementById('log-console-body');
      const logSearch = document.getElementById('log-search');
      const logStatusDot = document.getElementById('log-status-dot');
      const logStatusText = document.getElementById('log-status-text');
      
      let logsEventSource = null;
      let autoScroll = true;
      let currentFilter = "";
      
      function appendLogLine(text) {
        const line = document.createElement('div');
        line.className = 'log-line';
        
        // Basic ANSI color stripping for cleaner display if backend sends colors
        text = text.replace(/\\x1B\\[[0-9;]*[a-zA-Z]/g, '');
        line.innerText = text;

        if (currentFilter && !text.toLowerCase().includes(currentFilter)) {
          line.classList.add('hidden');
        }

        logBody.appendChild(line);
        
        // Prevent DOM overflow (keep last 2000 lines)
        if (logBody.children.length > 2000) {
          logBody.removeChild(logBody.firstChild);
        }

        if (autoScroll) {
          logBody.scrollTop = logBody.scrollHeight;
        }
      }

      document.getElementById('live-logs-btn').onclick = () => {
        if (!keycloak.authenticated && false) {
          alert('Please login to view Server Logs');
          return;
        }
        liveLogsModal.style.display = 'flex';
        logBody.innerHTML = '<div style="color: #555;">Connecting to live log stream...</div>';
        autoScroll = true;
        updateLogStatusUI();
        
        // Connect SSE
        logsEventSource = new EventSource('/api/system/logs/stream');
        
        logsEventSource.addEventListener('log', function(event) {
          // Remove connecting message on first log
          if (logBody.children.length === 1 && logBody.firstChild.innerText.includes('Connecting')) {
            logBody.innerHTML = '';
          }
          appendLogLine(event.data);
        });

        logsEventSource.onerror = function() {
          appendLogLine('[SSE Error] Disconnected from log stream.');
          logsEventSource.close();
        };
      };

      document.getElementById('compact-widget-btn').onclick = () => {
        if (!keycloak.authenticated && false) {
          alert('Please login to view system telemetry.');
          return;
        }
        window.open('/api/system/grid', 'MissionControlGrid', 'width=800,height=600,menubar=no,toolbar=no,location=no,status=no');
      };

      document.getElementById('live-logs-close').onclick = () => {
        liveLogsModal.style.display = 'none';
        if (logsEventSource) {
          logsEventSource.close();
          logsEventSource = null;
        }
      };

      // Filter Logic
      logSearch.addEventListener('input', (e) => {
        currentFilter = e.target.value.toLowerCase();
        const lines = logBody.getElementsByClassName('log-line');
        for (let i = 0; i < lines.length; i++) {
          const text = lines[i].innerText.toLowerCase();
          if (currentFilter && !text.includes(currentFilter)) {
            lines[i].classList.add('hidden');
          } else {
            lines[i].classList.remove('hidden');
          }
        }
        if (autoScroll) logBody.scrollTop = logBody.scrollHeight;
      });

      // Spacebar Pause/Play
      document.addEventListener('keydown', (e) => {
        // Only trigger if modal is open and user is not typing in the search box
        if (liveLogsModal.style.display === 'flex' && document.activeElement !== logSearch) {
          if (e.code === 'Space') {
            e.preventDefault(); // Prevent page scroll
            autoScroll = !autoScroll;
            updateLogStatusUI();
          }
        }
      });

      function updateLogStatusUI() {
        if (autoScroll) {
          logStatusDot.classList.remove('paused');
          logStatusText.innerText = 'Streaming (Space to Pause)';
        } else {
          logStatusDot.classList.add('paused');
          logStatusText.innerText = 'Paused Auto-scroll (Space to Resume)';
        }
      }

      // Fleet Registry Service Discovery
      const swagSelect = document.getElementById('swag-service-select');
      const fleetRegistry = JSON.parse(localStorage.getItem('goduck_fleet_registry')) || [];
      
      if (fleetRegistry.length > 0) {
        swagSelect.style.display = 'inline-block';
        fleetRegistry.forEach(service => {
          const option = document.createElement('option');
          option.value = service.protocol + '//' + service.host + ':' + service.port + '/swagger.json';
          option.innerText = service.name + ' (:' + service.port + ')';
          swagSelect.appendChild(option);
        });
      }

      swagSelect.addEventListener('change', (e) => {
        if(!e.target.value) return;
        window.ui.specActions.updateUrl(e.target.value);
        window.ui.specActions.download(e.target.value);
      });
    };
  </script>
</body>
</html>`

        envProfile := os.Getenv("GO_PROFILE")
        if envProfile == "" && appConfig.Environment.ActiveProfile != "" {
            envProfile = appConfig.Environment.ActiveProfile
        }
        if envProfile == "" {
            envProfile = "dev"
        }
        envClass := "env-" + strings.ToLower(envProfile)
        envBadgeHtml := fmt.Sprintf(`<span class="env-badge %s">%s</span>`, envClass, strings.ToUpper(envProfile))

        htmlStr := strings.ReplaceAll(swaggerHTML, "ENV_BADGE_PLACEHOLDER", envBadgeHtml)
        htmlStr = strings.ReplaceAll(htmlStr, "KEYCLOAK_URL_PLACEHOLDER", appConfig.GoDuck.Security.KeycloakHost)
        htmlStr = strings.ReplaceAll(htmlStr, "KEYCLOAK_REALM_PLACEHOLDER", appConfig.GoDuck.Security.KeycloakRealm)
        htmlStr = strings.ReplaceAll(htmlStr, "KEYCLOAK_CLIENT_PLACEHOLDER", appConfig.GoDuck.Security.KeycloakAppClientID)
        htmlStr = strings.ReplaceAll(htmlStr, "WS_URL_PLACEHOLDER", appConfig.GoDuck.Messaging.MQTT.WSUrl)
        htmlStr = strings.ReplaceAll(htmlStr, "WS_USER_PLACEHOLDER", appConfig.GoDuck.Messaging.MQTT.WSUsername)
        htmlStr = strings.ReplaceAll(htmlStr, "WS_PASS_PLACEHOLDER", appConfig.GoDuck.Messaging.MQTT.WSPassword)

        c.Data(http.StatusOK, "text/html; charset=utf-8", []byte(htmlStr))
    }
    r.GET("/swagger", swaggerHandler)
    if apiPrefix != "" && apiPrefix != "/" {
        r.GET(apiPrefix+"/swagger", swaggerHandler)
    }

    // Management APIs (Run-time DB onboarding)
    mgmt := r.Group("/management")
    mgmt.Use(middleware.JWTMiddleware())
    mgmt.Use(middleware.SuperAdminRoleMiddleware(appConfig))
    {
        mgmt.POST("/tenant/assign", management.CreateDatabaseAndMigrate(masterDB))
        mgmt.GET("/tenant/provisions", management.ListTenantProvisions(masterDB))

        // Access Policy administration. Inherits the group's JWT +
        // SuperAdminRoleMiddleware, so only the configured super admin role can
        // read or change authorization rules.
        mgmt.GET("/access-policy", management.ListAccessPolicies(masterDB))
        mgmt.POST("/access-policy", management.CreateAccessPolicy(masterDB))
        mgmt.PUT("/access-policy/:id", management.UpdateAccessPolicy(masterDB))
        mgmt.PATCH("/access-policy/:id/toggle", management.ToggleAccessPolicy(masterDB))
        mgmt.DELETE("/access-policy/:id", management.DeleteAccessPolicy(masterDB))
        // Dry-run a request against the live rule set without issuing it.
        mgmt.POST("/access-policy/simulate", management.SimulateAccessPolicy(masterDB))
    }

    // Reuse apiPrefix declared above

    // Open Application APIs (No Auth)
    openApi := r.Group(apiPrefix + "/open")
    if appConfig.GoDuck.Multitenancy.Enabled {
        openApi.Use(middleware.PublicTenantMiddleware(masterDB, appConfig))
    }
    {
        // Region Public Routes
        // Country Public Routes
        // Location Public Routes
        // Department Public Routes
        // Task Public Routes
        // Employee Public Routes
        // Job Public Routes
        // JobHistory Public Routes
    }

    // Secured Application APIs
    api := r.Group(apiPrefix)
    api.Use(middleware.JWTMiddleware())
    api.Use(middleware.TenantMiddleware(masterDB, appConfig))
    // Log request DB resolution for debugging
    api.Use(func(c *gin.Context) {
        if dbName, ok := c.Get("resolvedDB"); ok {
            fmt.Printf("[LOG] %s %s using DB: %s\n", c.Request.Method, c.Request.URL.Path, dbName.(string))
        }
        c.Next()
    })
    api.Use(middleware.AuditMiddleware(masterDB))
    api.Use(middleware.MeteringMiddleware(masterDB))
    {
        // Silo Portfolio
        api.GET("/silos/me", management.GetMySilos(masterDB))

        // Business Reporting APIs
        meteringCtrl := controllers.MeteringController{DB: masterDB}
        api.GET("/metering/usage", meteringCtrl.GetUsage)
        api.GET("/metering/history", meteringCtrl.GetHistory)
        api.GET("/system/golden-signals", meteringCtrl.GetGoldenSignals)

        // --- Infrastructure/Confidential Layer ---
        admin := r.Group(apiPrefix + "/admin")
        admin.Use(middleware.JWTMiddleware())
        admin.Use(middleware.SuperAdminRoleMiddleware(appConfig))
        {
            auditCtrl := controllers.AuditController{DB: masterDB}
            admin.GET("/audit", auditCtrl.GetLogs)
            admin.POST("/metering/limit", meteringCtrl.SetLimit)
        }

        // Search & Dynamic Join
        searchCtrl := controllers.SearchController{DB: masterDB, MongoClient: masterMongo}
        // DynamicJoin MUST be registered before the wildcard :table route
        api.GET("/rpc/join/:entityA/:entityB", searchCtrl.DynamicJoin)
        api.GET("/rpc/:table", searchCtrl.GenericSearch)

        // Global AI SQL Executor
        aiCtrl := controllers.AIController{Config: appConfig}
        api.POST("/ask", aiCtrl.Ask)


        // Elasticsearch Global Search (Removed in favor of per-entity native routes)
        // if appConfig.GoDuck.Elasticsearch.Enabled {
        //     esCtrl := controllers.NewESSearchController(appConfig)
        //     api.GET("/search/:entity", esCtrl.GlobalSearch)
        // }

        // Global Storage Endpoints
        storageCtrl := controllers.StorageController{}
        api.POST("/storage/upload", storageCtrl.Upload)
        
        // Exact Retrieval (Requires ?provider=)
        api.GET("/storage/download/*key", storageCtrl.Download)
        
        // Distributed Cross-Scan Retrieval (No provider required)
        api.GET("/storage/scan/*key", storageCtrl.CrossScanDownload)

        // Region Routes
        regionCtrl := controllers.RegionController{
            DB: masterDB,
            Config: appConfig,
        }
        api.GET("/regions/check-unique", regionCtrl.CheckUnique)
        api.GET("/regions/autocomplete", regionCtrl.Autocomplete)
        api.POST("/regions/:id/clone", regionCtrl.Clone)
        api.GET("/regions/stats", regionCtrl.Stats)
        api.GET("/regions/aggregate", regionCtrl.Aggregate)
        api.GET("/regions/group", regionCtrl.GroupBy)
        api.GET("/regions/pivot", regionCtrl.Pivot)
        api.GET("/regions/trends", regionCtrl.Trends)
        api.GET("/regions/autocomplete/cascade", regionCtrl.CascadingAutocomplete)
        api.POST("/regions/bulk/transition", regionCtrl.BulkTransition)
        api.GET("/regions/export", regionCtrl.Export)
        api.GET("/regions/:id/impact", regionCtrl.Impact)
        api.GET("/regions/:id/timeline", regionCtrl.Timeline)
        api.POST("/regions/:id/anonymize", regionCtrl.Anonymize)
        api.POST("/regions", regionCtrl.Create)
        api.POST("/regions/bulk", regionCtrl.BulkCreate)
        api.GET("/regions", regionCtrl.GetAll)
        // JoinWith MUST be before /:id to avoid Gin wildcard conflict
        api.GET("/regions/join/:entityB", regionCtrl.JoinWith)
        api.GET("/regions/:id", regionCtrl.GetByID)
        api.PUT("/regions/:id", regionCtrl.Update)
        api.PUT("/regions/bulk", regionCtrl.BulkUpdate)
        api.PATCH("/regions/:id", regionCtrl.Patch)
        api.PATCH("/regions/bulk", regionCtrl.BulkPatch)
        api.DELETE("/regions/:id", regionCtrl.Delete)
        // Country Routes
        countryCtrl := controllers.CountryController{
            DB: masterDB,
            Config: appConfig,
        }
        api.GET("/countrys/check-unique", countryCtrl.CheckUnique)
        api.GET("/countrys/autocomplete", countryCtrl.Autocomplete)
        api.POST("/countrys/:id/clone", countryCtrl.Clone)
        api.GET("/countrys/stats", countryCtrl.Stats)
        api.GET("/countrys/aggregate", countryCtrl.Aggregate)
        api.GET("/countrys/group", countryCtrl.GroupBy)
        api.GET("/countrys/pivot", countryCtrl.Pivot)
        api.GET("/countrys/trends", countryCtrl.Trends)
        api.GET("/countrys/autocomplete/cascade", countryCtrl.CascadingAutocomplete)
        api.POST("/countrys/bulk/transition", countryCtrl.BulkTransition)
        api.GET("/countrys/export", countryCtrl.Export)
        api.GET("/countrys/:id/impact", countryCtrl.Impact)
        api.GET("/countrys/:id/timeline", countryCtrl.Timeline)
        api.POST("/countrys/:id/anonymize", countryCtrl.Anonymize)
        api.POST("/countrys", countryCtrl.Create)
        api.POST("/countrys/bulk", countryCtrl.BulkCreate)
        api.GET("/countrys", countryCtrl.GetAll)
        // JoinWith MUST be before /:id to avoid Gin wildcard conflict
        api.GET("/countrys/join/:entityB", countryCtrl.JoinWith)
        api.GET("/countrys/:id", countryCtrl.GetByID)
        api.PUT("/countrys/:id", countryCtrl.Update)
        api.PUT("/countrys/bulk", countryCtrl.BulkUpdate)
        api.PATCH("/countrys/:id", countryCtrl.Patch)
        api.PATCH("/countrys/bulk", countryCtrl.BulkPatch)
        api.DELETE("/countrys/:id", countryCtrl.Delete)
        // Location Routes
        locationCtrl := controllers.LocationController{
            DB: masterDB,
            Config: appConfig,
        }
        api.GET("/locations/check-unique", locationCtrl.CheckUnique)
        api.GET("/locations/autocomplete", locationCtrl.Autocomplete)
        api.POST("/locations/:id/clone", locationCtrl.Clone)
        api.GET("/locations/stats", locationCtrl.Stats)
        api.GET("/locations/aggregate", locationCtrl.Aggregate)
        api.GET("/locations/group", locationCtrl.GroupBy)
        api.GET("/locations/pivot", locationCtrl.Pivot)
        api.GET("/locations/trends", locationCtrl.Trends)
        api.GET("/locations/autocomplete/cascade", locationCtrl.CascadingAutocomplete)
        api.POST("/locations/bulk/transition", locationCtrl.BulkTransition)
        api.GET("/locations/export", locationCtrl.Export)
        api.GET("/locations/:id/impact", locationCtrl.Impact)
        api.GET("/locations/:id/timeline", locationCtrl.Timeline)
        api.POST("/locations/:id/anonymize", locationCtrl.Anonymize)
        api.POST("/locations", locationCtrl.Create)
        api.POST("/locations/bulk", locationCtrl.BulkCreate)
        api.GET("/locations", locationCtrl.GetAll)
        // JoinWith MUST be before /:id to avoid Gin wildcard conflict
        api.GET("/locations/join/:entityB", locationCtrl.JoinWith)
        api.GET("/locations/:id", locationCtrl.GetByID)
        api.PUT("/locations/:id", locationCtrl.Update)
        api.PUT("/locations/bulk", locationCtrl.BulkUpdate)
        api.PATCH("/locations/:id", locationCtrl.Patch)
        api.PATCH("/locations/bulk", locationCtrl.BulkPatch)
        api.DELETE("/locations/:id", locationCtrl.Delete)
        // Department Routes
        departmentCtrl := controllers.DepartmentController{
            DB: masterDB,
            Config: appConfig,
        }
        api.GET("/departments/check-unique", departmentCtrl.CheckUnique)
        api.GET("/departments/autocomplete", departmentCtrl.Autocomplete)
        api.POST("/departments/:id/clone", departmentCtrl.Clone)
        api.GET("/departments/stats", departmentCtrl.Stats)
        api.GET("/departments/aggregate", departmentCtrl.Aggregate)
        api.GET("/departments/group", departmentCtrl.GroupBy)
        api.GET("/departments/pivot", departmentCtrl.Pivot)
        api.GET("/departments/trends", departmentCtrl.Trends)
        api.GET("/departments/autocomplete/cascade", departmentCtrl.CascadingAutocomplete)
        api.POST("/departments/bulk/transition", departmentCtrl.BulkTransition)
        api.GET("/departments/export", departmentCtrl.Export)
        api.GET("/departments/:id/impact", departmentCtrl.Impact)
        api.GET("/departments/:id/timeline", departmentCtrl.Timeline)
        api.POST("/departments/:id/anonymize", departmentCtrl.Anonymize)
        api.POST("/departments", departmentCtrl.Create)
        api.POST("/departments/bulk", departmentCtrl.BulkCreate)
        api.GET("/departments", departmentCtrl.GetAll)
        // JoinWith MUST be before /:id to avoid Gin wildcard conflict
        api.GET("/departments/join/:entityB", departmentCtrl.JoinWith)
        api.GET("/departments/:id", departmentCtrl.GetByID)
        api.PUT("/departments/:id", departmentCtrl.Update)
        api.PUT("/departments/bulk", departmentCtrl.BulkUpdate)
        api.PATCH("/departments/:id", departmentCtrl.Patch)
        api.PATCH("/departments/bulk", departmentCtrl.BulkPatch)
        api.DELETE("/departments/:id", departmentCtrl.Delete)
        // Task Routes
        taskCtrl := controllers.TaskController{
            DB: masterDB,
            Config: appConfig,
        }
        api.GET("/tasks/check-unique", taskCtrl.CheckUnique)
        api.GET("/tasks/autocomplete", taskCtrl.Autocomplete)
        api.POST("/tasks/:id/clone", taskCtrl.Clone)
        api.GET("/tasks/stats", taskCtrl.Stats)
        api.GET("/tasks/aggregate", taskCtrl.Aggregate)
        api.GET("/tasks/group", taskCtrl.GroupBy)
        api.GET("/tasks/pivot", taskCtrl.Pivot)
        api.GET("/tasks/trends", taskCtrl.Trends)
        api.GET("/tasks/autocomplete/cascade", taskCtrl.CascadingAutocomplete)
        api.POST("/tasks/bulk/transition", taskCtrl.BulkTransition)
        api.GET("/tasks/export", taskCtrl.Export)
        api.GET("/tasks/:id/impact", taskCtrl.Impact)
        api.GET("/tasks/:id/timeline", taskCtrl.Timeline)
        api.POST("/tasks/:id/anonymize", taskCtrl.Anonymize)
        api.POST("/tasks", taskCtrl.Create)
        api.POST("/tasks/bulk", taskCtrl.BulkCreate)
        api.GET("/tasks", taskCtrl.GetAll)
        // JoinWith MUST be before /:id to avoid Gin wildcard conflict
        api.GET("/tasks/join/:entityB", taskCtrl.JoinWith)
        api.GET("/tasks/:id", taskCtrl.GetByID)
        api.PUT("/tasks/:id", taskCtrl.Update)
        api.PUT("/tasks/bulk", taskCtrl.BulkUpdate)
        api.PATCH("/tasks/:id", taskCtrl.Patch)
        api.PATCH("/tasks/bulk", taskCtrl.BulkPatch)
        api.DELETE("/tasks/:id", taskCtrl.Delete)
        // Employee Routes
        employeeCtrl := controllers.EmployeeController{
            DB: masterDB,
            Config: appConfig,
        }
        api.GET("/employees/check-unique", employeeCtrl.CheckUnique)
        api.GET("/employees/autocomplete", employeeCtrl.Autocomplete)
        api.POST("/employees/:id/clone", employeeCtrl.Clone)
        api.GET("/employees/stats", employeeCtrl.Stats)
        api.GET("/employees/aggregate", employeeCtrl.Aggregate)
        api.GET("/employees/group", employeeCtrl.GroupBy)
        api.GET("/employees/pivot", employeeCtrl.Pivot)
        api.GET("/employees/trends", employeeCtrl.Trends)
        api.GET("/employees/autocomplete/cascade", employeeCtrl.CascadingAutocomplete)
        api.POST("/employees/bulk/transition", employeeCtrl.BulkTransition)
        api.GET("/employees/export", employeeCtrl.Export)
        api.GET("/employees/:id/impact", employeeCtrl.Impact)
        api.GET("/employees/:id/timeline", employeeCtrl.Timeline)
        api.POST("/employees/:id/anonymize", employeeCtrl.Anonymize)
        api.POST("/employees", employeeCtrl.Create)
        api.POST("/employees/bulk", employeeCtrl.BulkCreate)
        api.GET("/employees", employeeCtrl.GetAll)
        // JoinWith MUST be before /:id to avoid Gin wildcard conflict
        api.GET("/employees/join/:entityB", employeeCtrl.JoinWith)
        api.GET("/employees/:id", employeeCtrl.GetByID)
        api.PUT("/employees/:id", employeeCtrl.Update)
        api.PUT("/employees/bulk", employeeCtrl.BulkUpdate)
        api.PATCH("/employees/:id", employeeCtrl.Patch)
        api.PATCH("/employees/bulk", employeeCtrl.BulkPatch)
        api.DELETE("/employees/:id", employeeCtrl.Delete)
        // Job Routes
        jobCtrl := controllers.JobController{
            DB: masterDB,
            Config: appConfig,
        }
        api.GET("/jobs/check-unique", jobCtrl.CheckUnique)
        api.GET("/jobs/autocomplete", jobCtrl.Autocomplete)
        api.POST("/jobs/:id/clone", jobCtrl.Clone)
        api.GET("/jobs/stats", jobCtrl.Stats)
        api.GET("/jobs/aggregate", jobCtrl.Aggregate)
        api.GET("/jobs/group", jobCtrl.GroupBy)
        api.GET("/jobs/pivot", jobCtrl.Pivot)
        api.GET("/jobs/trends", jobCtrl.Trends)
        api.GET("/jobs/autocomplete/cascade", jobCtrl.CascadingAutocomplete)
        api.POST("/jobs/bulk/transition", jobCtrl.BulkTransition)
        api.GET("/jobs/export", jobCtrl.Export)
        api.GET("/jobs/:id/impact", jobCtrl.Impact)
        api.GET("/jobs/:id/timeline", jobCtrl.Timeline)
        api.POST("/jobs/:id/anonymize", jobCtrl.Anonymize)
        api.POST("/jobs", jobCtrl.Create)
        api.POST("/jobs/bulk", jobCtrl.BulkCreate)
        api.GET("/jobs", jobCtrl.GetAll)
        // JoinWith MUST be before /:id to avoid Gin wildcard conflict
        api.GET("/jobs/join/:entityB", jobCtrl.JoinWith)
        api.GET("/jobs/:id", jobCtrl.GetByID)
        api.PUT("/jobs/:id", jobCtrl.Update)
        api.PUT("/jobs/bulk", jobCtrl.BulkUpdate)
        api.PATCH("/jobs/:id", jobCtrl.Patch)
        api.PATCH("/jobs/bulk", jobCtrl.BulkPatch)
        api.DELETE("/jobs/:id", jobCtrl.Delete)
        // JobHistory Routes
        jobhistoryCtrl := controllers.JobHistoryController{
            DB: masterDB,
            Config: appConfig,
        }
        api.GET("/jobhistorys/check-unique", jobhistoryCtrl.CheckUnique)
        api.GET("/jobhistorys/autocomplete", jobhistoryCtrl.Autocomplete)
        api.POST("/jobhistorys/:id/clone", jobhistoryCtrl.Clone)
        api.GET("/jobhistorys/stats", jobhistoryCtrl.Stats)
        api.GET("/jobhistorys/aggregate", jobhistoryCtrl.Aggregate)
        api.GET("/jobhistorys/group", jobhistoryCtrl.GroupBy)
        api.GET("/jobhistorys/pivot", jobhistoryCtrl.Pivot)
        api.GET("/jobhistorys/trends", jobhistoryCtrl.Trends)
        api.GET("/jobhistorys/autocomplete/cascade", jobhistoryCtrl.CascadingAutocomplete)
        api.POST("/jobhistorys/bulk/transition", jobhistoryCtrl.BulkTransition)
        api.GET("/jobhistorys/export", jobhistoryCtrl.Export)
        api.GET("/jobhistorys/:id/impact", jobhistoryCtrl.Impact)
        api.GET("/jobhistorys/:id/timeline", jobhistoryCtrl.Timeline)
        api.POST("/jobhistorys/:id/anonymize", jobhistoryCtrl.Anonymize)
        api.POST("/jobhistorys", jobhistoryCtrl.Create)
        api.POST("/jobhistorys/bulk", jobhistoryCtrl.BulkCreate)
        api.GET("/jobhistorys", jobhistoryCtrl.GetAll)
        // JoinWith MUST be before /:id to avoid Gin wildcard conflict
        api.GET("/jobhistorys/join/:entityB", jobhistoryCtrl.JoinWith)
        api.GET("/jobhistorys/:id", jobhistoryCtrl.GetByID)
        api.PUT("/jobhistorys/:id", jobhistoryCtrl.Update)
        api.PUT("/jobhistorys/bulk", jobhistoryCtrl.BulkUpdate)
        api.PATCH("/jobhistorys/:id", jobhistoryCtrl.Patch)
        api.PATCH("/jobhistorys/bulk", jobhistoryCtrl.BulkPatch)
        api.DELETE("/jobhistorys/:id", jobhistoryCtrl.Delete)
    }

    // GraphQL
    r.POST("/graphql", middleware.JWTMiddleware(), middleware.TenantMiddleware(masterDB, appConfig), func(c *gin.Context) {
        graph.HandleGraphQLRequest(c)
    })

    // WebSockets
    wsDispatcher := ws.NewDispatcher(masterDB)
    // Go-Sync Offline Engine
    syncService := gosync.NewSyncService(masterDB)

    // Snapshot is standard REST, so it stays on the main API router
    api.GET("/system/sync/snapshot", syncService.HandleSnapshot)

    if appConfig.GoDuck.Server.WS.Enabled && appConfig.GoDuck.Server.WS.Port > 0 {
        wsRouter := gin.Default()
        wsRouter.Use(middleware.CORSMiddleware(appConfig))
        wsRouter.Use(middleware.AccessPolicyMiddleware(masterDB, appConfig))

        wsRouter.GET("/ws", middleware.JWTMiddleware(), middleware.TenantMiddleware(masterDB, appConfig), wsDispatcher.HandleConnection)

        wsApi := wsRouter.Group(appConfig.GoDuck.Server.REST.ApiPathPrefix)
        wsApi.Use(middleware.JWTMiddleware())
        wsApi.Use(middleware.TenantMiddleware(masterDB, appConfig))
        wsApi.Use(middleware.AuditMiddleware(masterDB))
        wsApi.Use(middleware.MeteringMiddleware(masterDB))

        wsApi.GET("/system/sync/stream", syncService.HandleStream)

        go func() {
            wsPort := fmt.Sprintf(":%d", appConfig.GoDuck.Server.WS.Port)
            logger.Info("Starting dedicated WebSocket server on %s", wsPort)
            if err := wsRouter.Run(wsPort); err != nil {
                logger.Error("Dedicated WebSocket server failed: %v", err)
            }
        }()
    } else {
        r.GET("/ws", middleware.JWTMiddleware(), middleware.TenantMiddleware(masterDB, appConfig), wsDispatcher.HandleConnection)
        api.GET("/system/sync/stream", syncService.HandleStream)
    }

    // Call custom routes hook
    setupCustomRoutes(r, api, openApi)

    return r
}

func serveDynamicSwagger(appConfig *config.Config) gin.HandlerFunc {
	swaggerBytes, err := os.ReadFile("./docs/swagger.json")
	if err != nil {
		return func(c *gin.Context) {
			c.JSON(500, gin.H{"error": "swagger.json not found"})
		}
	}

	genPrefix := "/test-go-duck/api"

	return func(c *gin.Context) {
		runtimePrefix := appConfig.GoDuck.Server.REST.ApiPathPrefix
		if runtimePrefix == "" {
			runtimePrefix = "/api"
		}

		if runtimePrefix != genPrefix {
			content := strings.ReplaceAll(string(swaggerBytes), "\""+genPrefix, "\""+runtimePrefix)
			c.Data(200, "application/json", []byte(content))
			return
		}

		c.Data(200, "application/json", swaggerBytes)
	}
}
