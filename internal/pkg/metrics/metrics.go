package metrics

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/go-kratos/kratos/v2/middleware"
	"github.com/go-kratos/kratos/v2/transport"
)

type Collector struct {
	mu       sync.RWMutex
	requests map[string]int64
	errors   map[string]int64
	latency  map[string]time.Duration
}

func NewCollector() *Collector {
	return &Collector{
		requests: make(map[string]int64),
		errors:   make(map[string]int64),
		latency:  make(map[string]time.Duration),
	}
}

func (c *Collector) Server() middleware.Middleware {
	return func(next middleware.Handler) middleware.Handler {
		return func(ctx context.Context, req any) (any, error) {
			operation := "unknown"
			if tr, ok := transport.FromServerContext(ctx); ok && tr.Operation() != "" {
				operation = tr.Operation()
			}
			start := time.Now()
			reply, err := next(ctx, req)
			c.observe(operation, time.Since(start), err != nil)
			return reply, err
		}
	}
}

func (c *Collector) Handler(w http.ResponseWriter, _ *http.Request) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	for op, count := range c.requests {
		label := sanitize(op)
		fmt.Fprintf(w, "campuslink_requests_total{operation=%q} %d\n", label, count)
		fmt.Fprintf(w, "campuslink_request_errors_total{operation=%q} %d\n", label, c.errors[op])
		fmt.Fprintf(w, "campuslink_request_latency_seconds_sum{operation=%q} %.6f\n", label, c.latency[op].Seconds())
	}
}

func (c *Collector) observe(operation string, latency time.Duration, failed bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.requests[operation]++
	if failed {
		c.errors[operation]++
	}
	c.latency[operation] += latency
}

func sanitize(operation string) string {
	operation = strings.ReplaceAll(operation, "\\", "_")
	operation = strings.ReplaceAll(operation, "\n", "_")
	return operation
}
