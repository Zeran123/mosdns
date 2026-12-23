package fastforward

import (
	"context"
	"sync"
	"time"

	"github.com/miekg/dns"
	"github.com/prometheus/client_golang/prometheus"
)

type health struct {
	mu               sync.Mutex
	failures, active int
	open             bool
	recovered        time.Time
	wake             chan struct{}
	healthy          prometheus.Gauge
	skipped, probes  prometheus.Counter
}

// Reserve before launching a worker. Skipped upstreams don't consume the fan-out limit.
func (u *upstreamWrapper) reserve() bool {
	h := &u.health
	h.mu.Lock()
	defer h.mu.Unlock()
	limit := 0
	if u.cfg.Socks5 != "" {
		limit = 32
	}
	if !h.recovered.IsZero() {
		seconds := int(time.Since(h.recovered) / time.Second)
		if seconds < 5 {
			limit = 1 << seconds
		} else {
			h.recovered = time.Time{}
		}
	}
	if h.open || limit > 0 && h.active >= limit {
		h.skipped.Inc()
		return false
	}
	h.active++
	return true
}

func (u *upstreamWrapper) finish(success bool, ctxErr error) {
	h := &u.health
	h.mu.Lock()
	defer h.mu.Unlock()
	h.active--
	if h.open || ctxErr == context.Canceled {
		return
	}
	if success {
		h.failures = 0
		return
	}
	h.failures++
	if h.failures >= u.cfg.FailureThreshold {
		h.open = true
		h.healthy.Set(0)
		h.wake <- struct{}{}
	}
}

// Use the same connection pool and routing options as foreground queries.
// A root NS probe contains no client name and also primes TLS and HTTP/2.
func (u *upstreamWrapper) monitor(ctx context.Context) {
	h := &u.health
	probe := func() bool {
		probeCtx, cancel := context.WithTimeout(ctx, queryTimeout)
		defer cancel()
		h.probes.Inc()
		r, err := u.u.ExchangeContext(probeCtx, new(dns.Msg).SetQuestion(".", dns.TypeNS))
		return err == nil && r != nil && r.Rcode == dns.RcodeSuccess
	}
	if u.cfg.Preconnect {
		probe()
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-h.wake:
		}
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Duration(u.cfg.HealthCheckInterval) * time.Second):
			}
			if probe() {
				h.mu.Lock()
				h.open = false
				h.failures = 0
				h.recovered = time.Now()
				h.healthy.Set(1)
				h.mu.Unlock()
				break
			}
		}
	}
}
