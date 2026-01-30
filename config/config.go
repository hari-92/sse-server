package config

import (
	"os"
	"strconv"
	"time"
)

type Config struct {
	Server struct {
		Port           string
		ReadTimeout    time.Duration
		WriteTimeout   time.Duration
		MaxHeaderBytes int
	}
	SSE struct {
		KeepAliveInterval time.Duration
		MaxConnections    int
		MessageBufferSize int
	}
}

func Load() *Config {
	var cfg Config

	// Server config
	cfg.Server.Port = getEnv("PORT", "8080")
	cfg.Server.ReadTimeout = getDuration("READ_TIMEOUT", 300*time.Second)
	cfg.Server.WriteTimeout = getDuration("WRITE_TIMEOUT", 300*time.Second)
	cfg.Server.MaxHeaderBytes = getInt("MAX_HEADER_BYTES", 1<<20) // 1MB

	// SSE config
	cfg.SSE.KeepAliveInterval = getDuration("KEEP_ALIVE_INTERVAL", 15*time.Second)
	cfg.SSE.MaxConnections = getInt("MAX_CONNECTIONS", 1000000)
	cfg.SSE.MessageBufferSize = getInt("MESSAGE_BUFFER_SIZE", 256)

	return &cfg
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

func getInt(key string, defaultValue int) int {
	if value := os.Getenv(key); value != "" {
		if intValue, err := strconv.Atoi(value); err == nil {
			return intValue
		}
	}
	return defaultValue
}

func getDuration(key string, defaultValue time.Duration) time.Duration {
	if value := os.Getenv(key); value != "" {
		if duration, err := time.ParseDuration(value); err == nil {
			return duration
		}
	}
	return defaultValue
}
