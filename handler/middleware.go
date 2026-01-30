package handler

import (
	"context"
	"net/http"
	"sync/atomic"
	"time"
)

// RateLimiter implements connection rate limiting
type RateLimiter struct {
	maxConnections     int64
	currentConnections int64
}

func NewRateLimiter(maxConnections int64) *RateLimiter {
	return &RateLimiter{
		maxConnections: maxConnections,
	}
}

func (rl *RateLimiter) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		current := atomic.LoadInt64(&rl.currentConnections)
		if current >= rl.maxConnections {
			http.Error(w, "Too many connections", http.StatusServiceUnavailable)
			return
		}

		atomic.AddInt64(&rl.currentConnections, 1)
		defer atomic.AddInt64(&rl.currentConnections, -1)

		next.ServeHTTP(w, r)
	})
}

// TimeoutMiddleware sets timeout for connections
func TimeoutMiddleware(timeout time.Duration) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ctx := r.Context()
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, timeout)
			defer cancel()

			r = r.WithContext(ctx)
			next.ServeHTTP(w, r)
		})
	}
}
