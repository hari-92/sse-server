package handler

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"sse-server/config"
	"sse-server/manager"
)

type SSEHandler struct {
	connectionManager *manager.ConnectionManager
	broadcastManager  *manager.BroadcastManager
	config            *config.Config
}

func NewSSEHandler(cm *manager.ConnectionManager, bm *manager.BroadcastManager, cfg *config.Config) *SSEHandler {
	return &SSEHandler{
		connectionManager: cm,
		broadcastManager:  bm,
		config:            cfg,
	}
}

func (h *SSEHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Set headers for SSE
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("X-Accel-Buffering", "no") // Disable nginx buffering

	// Create flusher
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "Streaming unsupported", http.StatusInternalServerError)
		return
	}

	// Generate unique client ID
	clientID := generateClientID()

	// Get client info
	ip := getClientIP(r)
	userAgent := r.UserAgent()

	// Create client from pool
	client := manager.NewClientFromPool(clientID, ip, userAgent)

	// Parse groups from query: /events?groups=room1,room2
	groupsParam := r.URL.Query().Get("groups")
	var groups []string
	if groupsParam != "" {
		for _, g := range strings.Split(groupsParam, ",") {
			if g = strings.TrimSpace(g); g != "" {
				groups = append(groups, g)
			}
		}
	}

	// Register client
	h.connectionManager.RegisterClient(client)
	if h.broadcastManager != nil && len(groups) > 0 {
		h.broadcastManager.JoinClientToGroups(client, groups)
	}
	defer func() {
		if h.broadcastManager != nil {
			h.broadcastManager.LeaveClientFromAllGroups(client.ID)
		}
		h.connectionManager.UnregisterClient(client)
		manager.ReturnClientToPool(client)
	}()

	// Send initial connection event
	initialEvent := map[string]interface{}{
		"event":   "connected",
		"data":    clientID,
		"time":    time.Now().Unix(),
		"clients": h.connectionManager.GetClientCount(),
	}

	if err := sendEvent(w, initialEvent); err != nil {
		return
	}
	flusher.Flush()

	// Context for handling client disconnect
	ctx := r.Context()

	// Keep-alive ticker
	keepAliveTicker := time.NewTicker(h.config.SSE.KeepAliveInterval)
	defer keepAliveTicker.Stop()

	// Message handling loop
	for {
		select {
		case <-ctx.Done():
			// Client disconnected
			return

		case <-client.Done:
			// Server-initiated disconnect
			return

		case message, ok := <-client.Messages:
			if !ok {
				// Channel closed
				return
			}

			// Update last seen
			client.UpdateLastSeen()

			// Send message to client
			if _, err := fmt.Fprintf(w, "data: %s\n\n", message); err != nil {
				return
			}
			flusher.Flush()

		case <-keepAliveTicker.C:
			// Send keep-alive comment
			if _, err := fmt.Fprintf(w, ": keep-alive\n\n"); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

func (h *SSEHandler) BroadcastHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var payload struct {
		Message string                   `json:"message"`
		Event   string                   `json:"event"`
		Data    json.RawMessage          `json:"data"`
		Target  *manager.BroadcastTarget `json:"target"`
	}

	contentType := r.Header.Get("Content-Type")
	if contentType == "application/json" && r.Body != nil && r.ContentLength != 0 {
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			http.Error(w, "Invalid JSON", http.StatusBadRequest)
			return
		}
	} else {
		// Support query params: ?message=hello or ?event=myevent&message=hello
		payload.Message = r.URL.Query().Get("message")
		payload.Event = r.URL.Query().Get("event")
	}

	// Require at least message or data
	if payload.Message == "" && len(payload.Data) == 0 {
		http.Error(w, "Missing message or data", http.StatusBadRequest)
		return
	}

	// Create SSE formatted message
	eventMessage := buildEventMessage(payload.Event, payload.Data, payload.Message)
	if len(eventMessage) == 0 {
		http.Error(w, "Missing message or data", http.StatusBadRequest)
		return
	}

	// Use BroadcastManager when available (supports target by groups/client_ids/all)
	if h.broadcastManager != nil {
		msg := &manager.BroadcastMessage{
			Event:     payload.Event,
			Data:      payload.Data,
			Message:   payload.Message,
			Target:    payload.Target,
			Timestamp: time.Now(),
		}
		if msg.Target == nil {
			msg.Target = &manager.BroadcastTarget{All: true}
		} else if !msg.Target.All && len(msg.Target.Groups) == 0 && len(msg.Target.ClientIDs) == 0 {
			msg.Target.All = true
		}
		if h.broadcastManager.Broadcast(msg) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			json.NewEncoder(w).Encode(map[string]interface{}{
				"status":  "accepted",
				"clients": h.connectionManager.GetClientCount(),
			})
			return
		}
		// Queue full, fallback to direct broadcast to all
	}

	// Default: broadcast to all connected clients (ConnectionManager)
	h.connectionManager.Broadcast(eventMessage)

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status":  "accepted",
		"clients": h.connectionManager.GetClientCount(),
	})
}

func (h *SSEHandler) StatusHandler(w http.ResponseWriter, r *http.Request) {
	status := map[string]interface{}{
		"connected_clients": h.connectionManager.GetClientCount(),
		"timestamp":         time.Now().Unix(),
		"uptime":            time.Since(startTime).String(),
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(status)
}

func generateClientID() string {
	b := make([]byte, 16)
	rand.Read(b)
	return base64.URLEncoding.EncodeToString(b)
}

func getClientIP(r *http.Request) string {
	// Check for forwarded headers
	if ip := r.Header.Get("X-Forwarded-For"); ip != "" {
		return strings.Split(ip, ",")[0]
	}
	if ip := r.Header.Get("X-Real-IP"); ip != "" {
		return ip
	}
	return strings.Split(r.RemoteAddr, ":")[0]
}

func sendEvent(w http.ResponseWriter, data interface{}) error {
	jsonData, err := json.Marshal(data)
	if err != nil {
		return err
	}

	_, err = fmt.Fprintf(w, "data: %s\n\n", jsonData)
	return err
}

func buildEventMessage(event string, data json.RawMessage, message string) []byte {
	var dataPart []byte
	if len(data) > 0 {
		dataPart = data
	} else if message != "" {
		// Always send valid JSON so clients can JSON.parse(event.data)
		dataPart, _ = json.Marshal(map[string]string{"message": message})
	} else {
		return nil
	}
	if event != "" {
		return []byte(fmt.Sprintf("event: %s\ndata: %s\n\n", event, dataPart))
	}
	return []byte(fmt.Sprintf("data: %s\n\n", dataPart))
}

var startTime = time.Now()
