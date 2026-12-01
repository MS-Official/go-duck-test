
package logger

import (
	"io"
	"log"
	"os"
	"sync"
	"go-duck-hybrid-test/config"

	"github.com/DataDog/datadog-go/statsd"
)

var (
	Statsd *statsd.Client
	GlobalLogBroker = NewLogBroker()
)

// LogBroker broadcasts log messages to SSE clients
type LogBroker struct {
	clients map[chan []byte]bool
	mu      sync.RWMutex
}

func NewLogBroker() *LogBroker {
	return &LogBroker{
		clients: make(map[chan []byte]bool),
	}
}

func (b *LogBroker) AddClient(client chan []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.clients[client] = true
}

func (b *LogBroker) RemoveClient(client chan []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.clients, client)
	close(client)
}

// Write implements io.Writer
func (b *LogBroker) Write(p []byte) (n int, err error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	
	msg := make([]byte, len(p))
	copy(msg, p)

	for client := range b.clients {
		select {
		case client <- msg:
		default:
			// Client channel full, drop to avoid blocking
		}
	}
	return len(p), nil
}

// InitLogger initializes the application logging and monitoring
func InitLogger(cfg *config.Config) {
	if cfg.GoDuck.Logging.Datadog.Enabled {
		log.Printf("Initializing Datadog Monitoring for service: %s", cfg.GoDuck.Logging.Datadog.Service)
		
		// In a real implementation, you'd use a Datadog logging hook or library
		// Here we initialize Statsd as an example of DD integration
		client, err := statsd.New("127.0.0.1:8125")
		if err == nil {
			Statsd = client
			Statsd.Namespace = cfg.GoDuck.Logging.Datadog.Service + "."
			Statsd.Tags = []string{"environment:" + cfg.Environment.ActiveProfile}
		} else {
			log.Printf("Warning: Failed to initialize Datadog statsd: %v", err)
		}
	} else {
		log.Println("Datadog logging is disabled. Using standard console output.")
	}

	// Set standard logger output
	log.SetFlags(log.LstdFlags | log.Lshortfile)
	
	// Create a MultiWriter to duplicate logs to both os.Stdout and the GlobalLogBroker
	mw := io.MultiWriter(os.Stdout, GlobalLogBroker)
	log.SetOutput(mw)
}

// Info logs information messages
func Info(format string, v ...interface{}) {
	log.Printf("[INFO] "+format, v...)
}

// Warn logs warning messages
func Warn(format string, v ...interface{}) {
	log.Printf("[WARN] "+format, v...)
}

// Error logs error messages
func Error(format string, v ...interface{}) {
	log.Printf("[ERROR] "+format, v...)
}

// Trace metric (example of DD analytics)
func TraceMetric(name string, value float64, tags []string) {
	if Statsd != nil {
		Statsd.Gauge(name, value, tags, 1)
	}
}
