package cache

import (
	"sync"
	"time"

	"github.com/IrineSistiana/mosdns/v5/pkg/query_context"
	"github.com/IrineSistiana/mosdns/v5/plugin/executable/sequence"
)

type hotQuery struct {
	hits  uint32
	last  time.Time
	query *query_context.Context
	next  sequence.ChainWalker
}

type hotSet struct {
	sync.Mutex
	entries map[key]*hotQuery
}

// Keep only the top N recent keys. Reuse the original chain and client routing
// context; do not synthesize a fresh lookup using a different resolver.
func (c *Cache) trackHot(k key, v *item, q *query_context.Context, next sequence.ChainWalker) {
	if opt := q.Q().IsEdns0(); opt != nil && len(opt.Option) > 0 {
		return
	}
	hits := v.hotHits.Add(1)
	if hits < 3 {
		return
	}
	c.hot.Lock()
	defer c.hot.Unlock()
	if current := c.hot.entries[k]; current != nil {
		current.hits = hits
		current.last = time.Now()
		return
	}
	if len(c.hot.entries) >= c.args.PrefetchTopN {
		var victim key
		lowest := hits
		for candidate, h := range c.hot.entries {
			if h.hits < lowest {
				victim = candidate
				lowest = h.hits
			}
		}
		if victim == "" {
			return
		}
		delete(c.hot.entries, victim)
	}
	c.hot.entries[k] = &hotQuery{hits: hits, last: time.Now(), query: q.Copy(), next: next}
}

func (c *Cache) prefetchLoop() {
	interval := time.Duration(c.args.PrefetchInterval) * time.Second
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-c.refreshCtx.Done():
			return
		case now := <-ticker.C:
			c.hot.Lock()
			for k, h := range c.hot.entries {
				v, _, ok := c.backend.Get(k)
				if !ok || now.Sub(h.last) > 2*interval || len(v.resp.Answer) == 0 {
					delete(c.hot.entries, k)
					continue
				}
				if v.expirationTime.Sub(now) <= interval+min(interval/10, time.Second) {
					c.schedule(k, v, h.query, h.next, "scheduled")
				}
			}
			c.hot.Unlock()
		}
	}
}
