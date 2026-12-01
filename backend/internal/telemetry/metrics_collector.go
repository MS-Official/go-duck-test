
package telemetry

import (
	"sync"
	"time"
	"fmt"
	"github.com/gin-gonic/gin"
	"go-duck-hybrid-test/config"
)

type EndpointStats struct {
	Count       int64   `json:"count"`
	MeanTime    float64 `json:"mean_time_ms"`
	MaxTime     float64 `json:"max_time_ms"`
	TotalTime   float64 `json:"-"`
}

type StatusStats struct {
	Count    int64   `json:"count"`
	MeanTime float64 `json:"mean_time_ms"`
	MaxTime  float64 `json:"max_time_ms"`
	TotalTime float64 `json:"-"`
}

type AppMetrics struct {
	Mu           sync.RWMutex
	StartTime    time.Time
	Endpoints    map[string]*EndpointStats
	StatusCodes  map[int]*StatusStats
	FailedCalls  int64
}

var globalMetrics = &AppMetrics{
	StartTime:   time.Now(),
	Endpoints:   make(map[string]*EndpointStats),
	StatusCodes: make(map[int]*StatusStats),
}

type MetricsBroker struct {
	clients map[chan *AppMetrics]bool
	mu      sync.Mutex
}

var GlobalMetricsBroker = &MetricsBroker{
	clients: make(map[chan *AppMetrics]bool),
}

func (b *MetricsBroker) AddClient(client chan *AppMetrics) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.clients[client] = true
}

func (b *MetricsBroker) RemoveClient(client chan *AppMetrics) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.clients, client)
	close(client)
}

func (b *MetricsBroker) Broadcast(metrics *AppMetrics) {
	metrics.Mu.RLock()
	safeCopy := AppMetrics{
		StartTime:   metrics.StartTime,
		Endpoints:   make(map[string]*EndpointStats),
		StatusCodes: make(map[int]*StatusStats),
		FailedCalls: metrics.FailedCalls,
	}
	for k, v := range metrics.Endpoints {
		safeCopy.Endpoints[k] = &EndpointStats{Count: v.Count, MeanTime: v.MeanTime, MaxTime: v.MaxTime, TotalTime: v.TotalTime}
	}
	for k, v := range metrics.StatusCodes {
		safeCopy.StatusCodes[k] = &StatusStats{Count: v.Count, MeanTime: v.MeanTime, MaxTime: v.MaxTime, TotalTime: v.TotalTime}
	}
	metrics.Mu.RUnlock()

	b.mu.Lock()
	defer b.mu.Unlock()
	for client := range b.clients {
		select {
		case client <- &safeCopy:
		default:
		}
	}
}

func init() {
	go func() {
		for {
			time.Sleep(1 * time.Second)
			GlobalMetricsBroker.Broadcast(globalMetrics)
		}
	}()
}

type timingResponseWriter struct {
	gin.ResponseWriter
	c *gin.Context
	start time.Time
}

func (w *timingResponseWriter) WriteHeader(statusCode int) {
	cacheMsObj, exists := w.c.Get("metric_valkey_ms")
	cacheName := "valkey"
	if !exists {
		cacheMsObj, _ = w.c.Get("metric_redis_ms")
		cacheName = "redis"
	}
	dbMsObj, _ := w.c.Get("metric_db_ms")
	
	cacheMs := 0.0
	if cacheMsObj != nil { cacheMs = cacheMsObj.(float64) }
	
	dbMs := 0.0
	if dbMsObj != nil { dbMs = dbMsObj.(float64) }
	
	totalMs := float64(time.Since(w.start).Microseconds()) / 1000.0
	appMs := totalMs - cacheMs - dbMs
	if appMs < 0 { appMs = 0 }
	
	w.Header().Set("Server-Timing", fmt.Sprintf("%s;dur=%.2f, db;dur=%.2f, app;dur=%.2f", cacheName, cacheMs, dbMs, appMs))
	
	w.ResponseWriter.WriteHeader(statusCode)
}

func MetricsTrackingMiddleware(cfg *config.Config) gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		
		blw := &timingResponseWriter{ResponseWriter: c.Writer, c: c, start: start}
		c.Writer = blw
		
		c.Next()
		duration := float64(time.Since(start).Milliseconds())
		
		status := c.Writer.Status()
		method := c.Request.Method
		path := c.FullPath()
		if path == "" {
			path = "unknown"
		}
		endpointKey := method + " " + path

		globalMetrics.Mu.Lock()
		defer globalMetrics.Mu.Unlock()

		// Status Code tracking
		if _, exists := globalMetrics.StatusCodes[status]; !exists {
			globalMetrics.StatusCodes[status] = &StatusStats{}
		}
		sStat := globalMetrics.StatusCodes[status]
		sStat.Count++
		sStat.TotalTime += duration
		sStat.MeanTime = sStat.TotalTime / float64(sStat.Count)
		if duration > sStat.MaxTime {
			sStat.MaxTime = duration
		}

		if status >= 400 {
			globalMetrics.FailedCalls++
		}

		// Endpoint tracking
		if _, exists := globalMetrics.Endpoints[endpointKey]; !exists {
			globalMetrics.Endpoints[endpointKey] = &EndpointStats{}
		}
		eStat := globalMetrics.Endpoints[endpointKey]
		eStat.Count++
		eStat.TotalTime += duration
		eStat.MeanTime = eStat.TotalTime / float64(eStat.Count)
		if duration > eStat.MaxTime {
			eStat.MaxTime = duration
		}
	}
}

func GetGlobalMetrics() *AppMetrics {
	return globalMetrics
}
