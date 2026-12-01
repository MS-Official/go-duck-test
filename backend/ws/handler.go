
package ws

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"gorm.io/gorm"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

type WSMessage struct {
	Action      string          `json:"action"`
	Payload     json.RawMessage `json:"payload"`
	Signature   string          `json:"signature"`
	TraceParent string          `json:"traceparent,omitempty"` // W3C TraceParent
}

type WSResponse struct {
	Action      string      `json:"action"`
	Data        interface{} `json:"data"`
	Error       string      `json:"error,omitempty"`
	TraceParent string      `json:"traceparent,omitempty"`
}

// RESToverWSDispatcher handles the mapping from WS actions to Controller logic
type RESToverWSDispatcher struct {
	DB *gorm.DB
    SecretKey []byte
	Tracer    trace.Tracer
}

func NewDispatcher(db *gorm.DB) *RESToverWSDispatcher {
	return &RESToverWSDispatcher{
		DB: db,
        SecretKey: []byte("go-duck-super-secret-key"),
		Tracer:    otel.Tracer("ws-dispatcher"),
	}
}

func (d *RESToverWSDispatcher) HandleConnection(c *gin.Context) {
	conn, err := upgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		log.Printf("WS Upgrade error: %v", err)
		return
	}
	defer conn.Close()

	for {
		_, message, err := conn.ReadMessage()
		if err != nil {
			break
		}

		var wsMsg WSMessage
		if err := json.Unmarshal(message, &wsMsg); err != nil {
			d.sendError(conn, "Invalid JSON format", wsMsg.Action, "")
			continue
		}

		// 1. Extract Parent Trace Context
		ctx := context.Background()
		if wsMsg.TraceParent != "" {
			propagator := otel.GetTextMapPropagator()
			ctx = propagator.Extract(ctx, propagation.HeaderCarrier{"traceparent": []string{wsMsg.TraceParent}})
		}

		// 2. Start WS-Action Span
		childCtx, span := d.Tracer.Start(ctx, fmt.Sprintf("WS Action: %s", wsMsg.Action))
		
        // 3. Verify Message Signature (Payload Integrity)
        if !d.verifySignature(wsMsg.Payload, wsMsg.Signature) {
            d.sendError(conn, "Invalid signature: Payload compromised", wsMsg.Action, wsMsg.TraceParent)
			span.End()
            continue
        }
		siloConns, exists := c.Get("tenantSiloConns")
		if !exists {
			d.sendError(conn, "Unauthorized: No tenant context", wsMsg.Action, wsMsg.TraceParent)
			span.End()
			continue
		}
		conns := siloConns.(map[string]*gorm.DB)

		// 4. Dispatch to MVC Controllers (Federated)
		d.dispatch(childCtx, conn, wsMsg, conns)
		span.End()
	}
}

func (d *RESToverWSDispatcher) verifySignature(payload []byte, signature string) bool {
    h := hmac.New(sha256.New, d.SecretKey)
    h.Write(payload)
    expectedSignature := hex.EncodeToString(h.Sum(nil))
    return hmac.Equal([]byte(expectedSignature), []byte(signature))
}

func (d *RESToverWSDispatcher) dispatch(ctx context.Context, conn *websocket.Conn, msg WSMessage, conns map[string]*gorm.DB) {
	// Inject current span into response header for client to trace back
	carrier := propagation.HeaderCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	tp := carrier.Get("traceparent")

	switch msg.Action {
    case "GET_REGIONS":
        federatedData := make(map[string]interface{})
        for role, db := range conns {
            var list []map[string]interface{}
            db.WithContext(ctx).Table("region").Find(&list)
            federatedData[role] = list
        }
        d.sendResponse(conn, msg.Action, federatedData, tp)
    case "CREATE_REGION":
        for role, db := range conns {
            _ = db // Acknowledge for POC
            // Simplified broadcast for POC
            d.sendResponse(conn, msg.Action, "Federated broadcast for Region to " + role, tp)
        }
        

    case "GET_COUNTRYS":
        federatedData := make(map[string]interface{})
        for role, db := range conns {
            var list []map[string]interface{}
            db.WithContext(ctx).Table("country").Find(&list)
            federatedData[role] = list
        }
        d.sendResponse(conn, msg.Action, federatedData, tp)
    case "CREATE_COUNTRY":
        for role, db := range conns {
            _ = db // Acknowledge for POC
            // Simplified broadcast for POC
            d.sendResponse(conn, msg.Action, "Federated broadcast for Country to " + role, tp)
        }
        

    case "GET_LOCATIONS":
        federatedData := make(map[string]interface{})
        for role, db := range conns {
            var list []map[string]interface{}
            db.WithContext(ctx).Table("location").Find(&list)
            federatedData[role] = list
        }
        d.sendResponse(conn, msg.Action, federatedData, tp)
    case "CREATE_LOCATION":
        for role, db := range conns {
            _ = db // Acknowledge for POC
            // Simplified broadcast for POC
            d.sendResponse(conn, msg.Action, "Federated broadcast for Location to " + role, tp)
        }
        

    case "GET_DEPARTMENTS":
        federatedData := make(map[string]interface{})
        for role, db := range conns {
            var list []map[string]interface{}
            db.WithContext(ctx).Table("department").Find(&list)
            federatedData[role] = list
        }
        d.sendResponse(conn, msg.Action, federatedData, tp)
    case "CREATE_DEPARTMENT":
        for role, db := range conns {
            _ = db // Acknowledge for POC
            // Simplified broadcast for POC
            d.sendResponse(conn, msg.Action, "Federated broadcast for Department to " + role, tp)
        }
        

    case "GET_TASKS":
        federatedData := make(map[string]interface{})
        for role, db := range conns {
            var list []map[string]interface{}
            db.WithContext(ctx).Table("task").Find(&list)
            federatedData[role] = list
        }
        d.sendResponse(conn, msg.Action, federatedData, tp)
    case "CREATE_TASK":
        for role, db := range conns {
            _ = db // Acknowledge for POC
            // Simplified broadcast for POC
            d.sendResponse(conn, msg.Action, "Federated broadcast for Task to " + role, tp)
        }
        

    case "GET_EMPLOYEES":
        federatedData := make(map[string]interface{})
        for role, db := range conns {
            var list []map[string]interface{}
            db.WithContext(ctx).Table("employee").Find(&list)
            federatedData[role] = list
        }
        d.sendResponse(conn, msg.Action, federatedData, tp)
    case "CREATE_EMPLOYEE":
        for role, db := range conns {
            _ = db // Acknowledge for POC
            // Simplified broadcast for POC
            d.sendResponse(conn, msg.Action, "Federated broadcast for Employee to " + role, tp)
        }
        

    case "GET_JOBS":
        federatedData := make(map[string]interface{})
        for role, db := range conns {
            var list []map[string]interface{}
            db.WithContext(ctx).Table("job").Find(&list)
            federatedData[role] = list
        }
        d.sendResponse(conn, msg.Action, federatedData, tp)
    case "CREATE_JOB":
        for role, db := range conns {
            _ = db // Acknowledge for POC
            // Simplified broadcast for POC
            d.sendResponse(conn, msg.Action, "Federated broadcast for Job to " + role, tp)
        }
        

    case "GET_JOBHISTORYS":
        federatedData := make(map[string]interface{})
        for role, db := range conns {
            var list []map[string]interface{}
            db.WithContext(ctx).Table("jobhistory").Find(&list)
            federatedData[role] = list
        }
        d.sendResponse(conn, msg.Action, federatedData, tp)
    case "CREATE_JOBHISTORY":
        for role, db := range conns {
            _ = db // Acknowledge for POC
            // Simplified broadcast for POC
            d.sendResponse(conn, msg.Action, "Federated broadcast for JobHistory to " + role, tp)
        }
        default:
		d.sendError(conn, "Unknown action", msg.Action, tp)
	}
}

func (d *RESToverWSDispatcher) sendResponse(conn *websocket.Conn, action string, data interface{}, tp string) {
	resp := WSResponse{Action: action, Data: data, TraceParent: tp}
	conn.WriteJSON(resp)
}

func (d *RESToverWSDispatcher) sendError(conn *websocket.Conn, err string, action string, tp string) {
	resp := WSResponse{Action: action, Error: err, TraceParent: tp}
	conn.WriteJSON(resp)
}
