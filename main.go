package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sse-server/config"
	"sse-server/handler"
	"sse-server/manager"
	"syscall"
	"time"
)

func main() {
	// Load configuration
	cfg := config.Load()

	// Initialize connection manager
	connectionManager := manager.NewConnectionManager()
	defer connectionManager.Shutdown()

	// Initialize broadcast manager (supports broadcast by group)
	broadcastManager := manager.NewBroadcastManager(connectionManager, 4)
	defer broadcastManager.Shutdown()

	// Initialize SSE handler
	sseHandler := handler.NewSSEHandler(connectionManager, broadcastManager, cfg)

	// Create router
	mux := http.NewServeMux()

	// SSE endpoint
	mux.Handle("/events", sseHandler)

	// Broadcast endpoint (for sending messages)
	mux.HandleFunc("/broadcast", sseHandler.BroadcastHandler)

	// Status endpoint
	mux.HandleFunc("/status", sseHandler.StatusHandler)

	// Health check
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	})

	// Apply middleware
	var httpHandler http.Handler = mux

	// Add rate limiting (optional, can be adjusted)
	rateLimiter := handler.NewRateLimiter(int64(cfg.SSE.MaxConnections))
	httpHandler = rateLimiter.Middleware(httpHandler)

	// Add timeout middleware
	httpHandler = handler.TimeoutMiddleware(cfg.Server.ReadTimeout)(httpHandler)

	// Configure server
	server := &http.Server{
		Addr:           ":" + cfg.Server.Port,
		Handler:        httpHandler,
		ReadTimeout:    cfg.Server.ReadTimeout,
		WriteTimeout:   cfg.Server.WriteTimeout,
		MaxHeaderBytes: cfg.Server.MaxHeaderBytes,
	}

	// OS tuning for high number of connections
	tuneSystemLimits()

	// Start server in goroutine
	go func() {
		log.Printf("Starting SSE server on port %s", cfg.Server.Port)
		log.Printf("Maximum connections: %d", cfg.SSE.MaxConnections)

		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("Server failed: %v", err)
		}
	}()

	// Graceful shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down server...")

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := server.Shutdown(ctx); err != nil {
		log.Fatalf("Server forced to shutdown: %v", err)
	}

	log.Println("Server exited properly")
}

func tuneSystemLimits() {
	// These are Linux-specific optimizations
	// In production, these should be set at OS level

	log.Println("Applying system optimizations for high connection count...")

	// Note: Actual sysctl tuning should be done at OS level
	// This is just for demonstration
}
