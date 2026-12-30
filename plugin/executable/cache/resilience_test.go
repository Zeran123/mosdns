package cache

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/IrineSistiana/mosdns/v5/pkg/query_context"
	"github.com/IrineSistiana/mosdns/v5/pkg/upstream"
	"github.com/IrineSistiana/mosdns/v5/plugin/executable/sequence"
	"github.com/miekg/dns"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

func TestGraceOnlyOnFailure(t *testing.T) {
	c := NewCache(&Args{LazyCacheTTL: 5, StaleGrace: 30}, Opts{})
	defer c.Close()
	q := new(dns.Msg).SetQuestion("example.org.", dns.TypeA)
	r := new(dns.Msg).SetReply(q)
	r.Answer = []dns.RR{&dns.A{Hdr: dns.RR_Header{Name: "example.org.", Rrtype: dns.TypeA, Class: 1, Ttl: 2}}}
	k := getMsgKey(q)
	c.save(k, r)
	v, expiry, _ := c.backend.Get(key(k))
	if expiry.Sub(v.staleUntil) != 30*time.Second {
		t.Fatal("grace not retained")
	}
	v.staleUntil = time.Now().Add(-time.Second)
	v.expirationTime = v.staleUntil
	var success bool
	f := sequence.ExecutableFunc(func(ctx context.Context, qc *query_context.Context) error {
		if success {
			qc.SetResponse(new(dns.Msg).SetRcode(qc.Q(), dns.RcodeNameError))
			return nil
		}
		return upstream.ErrUnavailable
	})
	next := sequence.NewChainWalker([]*sequence.ChainNode{{E: f}}, nil)
	q.Id++
	qc := query_context.NewContext(q)
	if err := c.Exec(t.Context(), qc, next); err != nil || qc.R() == nil || qc.R().Id != q.Id || len(qc.R().Answer) != 1 {
		t.Fatalf("no grace reply: %v", err)
	}
	success = true
	qc = query_context.NewContext(q)
	if err := c.Exec(t.Context(), qc, next); err != nil || qc.R().Rcode != dns.RcodeNameError {
		t.Fatalf("grace hid live reply: %v", err)
	}
}

func TestBoundRefreshAndPauseOnOutage(t *testing.T) {
	c := NewCache(&Args{LazyCacheTTL: 60}, Opts{})
	defer c.Close()
	release := make(chan struct{})
	var calls atomic.Int32
	started := make(chan struct{}, 64)
	f := sequence.ExecutableFunc(func(ctx context.Context, qc *query_context.Context) error {
		if qc.R() != nil {
			return nil
		}
		calls.Add(1)
		started <- struct{}{}
		select {
		case <-release:
		case <-ctx.Done():
		}
		return upstream.ErrUnavailable
	})
	next := sequence.NewChainWalker([]*sequence.ChainNode{{E: f}}, nil)
	for n := 0; n < 2*cap(refreshSlots); n++ {
		q := new(dns.Msg).SetQuestion(string(rune('a'+n))+".org.", dns.TypeA)
		c.backend.Store(key(getMsgKey(q)), &item{resp: new(dns.Msg).SetReply(q), expirationTime: time.Now().Add(-time.Second)}, time.Now().Add(time.Minute))
		if err := c.Exec(t.Context(), query_context.NewContext(q), next); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < cap(refreshSlots); i++ {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("underfilled refresh limit")
		}
	}
	close(release)
	deadline := time.Now().Add(time.Second)
	for len(refreshSlots) > 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if calls.Load() != int32(cap(refreshSlots)) || len(refreshSlots) > 0 {
		t.Fatalf("unexpected retry or concurrency: %d", calls.Load())
	}
}

func TestTimerPrefetchOnlyHot(t *testing.T) {
	c := NewCache(&Args{PrefetchInterval: 1, PrefetchTopN: 1}, Opts{})
	defer c.Close()
	calls := make(chan string, 4)
	f := sequence.ExecutableFunc(func(ctx context.Context, qc *query_context.Context) error {
		if qc.R() != nil {
			return nil
		}
		calls <- qc.Q().Question[0].Name
		r := new(dns.Msg).SetReply(qc.Q())
		r.Answer = []dns.RR{&dns.A{Hdr: dns.RR_Header{Name: qc.Q().Question[0].Name, Rrtype: dns.TypeA, Class: 1, Ttl: 2}}}
		qc.SetResponse(r)
		return nil
	})
	next := sequence.NewChainWalker([]*sequence.ChainNode{{E: f}}, nil)
	for _, name := range []string{"cold.test.", "hot.test."} {
		count := 4
		if name == "hot.test." {
			count = 6
		}
		for i := 0; i < count; i++ {
			qc := query_context.NewContext(new(dns.Msg).SetQuestion(name, dns.TypeA))
			if err := c.Exec(t.Context(), qc, next); err != nil {
				t.Fatal(err)
			}
		}
		if got := <-calls; got != name {
			t.Fatalf("wrong initial lookup: %s", got)
		}
	}
	select {
	case got := <-calls:
		if got != "hot.test." {
			t.Fatalf("unexpected scheduled refresh %q", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no refresh without client traffic")
	}
}

func TestTimerPrefetchAfterLazyHits(t *testing.T) {
	c := NewCache(&Args{LazyCacheTTL: 60, PrefetchInterval: 3}, Opts{})
	defer c.Close()
	q := new(dns.Msg).SetQuestion("lazy.test.", dns.TypeA)
	k := key(getMsgKey(q))
	reply := new(dns.Msg).SetReply(q)
	reply.Answer = []dns.RR{&dns.A{Hdr: dns.RR_Header{Name: "lazy.test.", Rrtype: dns.TypeA, Class: dns.ClassINET, Ttl: 1}}}
	now := time.Now()
	c.store(k, &item{resp: reply, storedTime: now.Add(-2 * time.Second), expirationTime: now.Add(-time.Second)}, now.Add(time.Minute))
	next := sequence.NewChainWalker([]*sequence.ChainNode{{E: sequence.ExecutableFunc(func(_ context.Context, qc *query_context.Context) error {
		if qc.R() == nil {
			qc.SetResponse(reply.Copy())
		}
		return nil
	})}}, nil)
	lazy := c.refreshTotal.WithLabelValues("lazy", "success")
	scheduled := c.refreshTotal.WithLabelValues("scheduled", "success")
	for i := 1; i <= 3; i++ {
		// Each lazy refresh replaces the entry. Query only after its new TTL expires.
		v, _, ok := c.backend.Get(k)
		require.True(t, ok)
		time.Sleep(time.Until(v.expirationTime))
		require.Zero(t, testutil.ToFloat64(scheduled))
		require.NoError(t, c.Exec(t.Context(), query_context.NewContext(q.Copy()), next))
		require.Eventually(t, func() bool { return testutil.ToFloat64(lazy) == float64(i) }, time.Second, 10*time.Millisecond)
	}
	require.Zero(t, testutil.ToFloat64(c.freshHitTotal))
	require.Equal(t, 3.0, testutil.ToFloat64(c.lazyHitTotal))
	require.Eventually(t, func() bool { return testutil.ToFloat64(scheduled) > 0 }, 4*time.Second, 10*time.Millisecond)
}

func TestTimerPrefetchLongTTL(t *testing.T) {
	c := NewCache(&Args{LazyCacheTTL: 7200, PrefetchInterval: 10}, Opts{})
	defer c.Close()

	q := new(dns.Msg).SetQuestion("longttl.test.", dns.TypeA)
	k := key(getMsgKey(q))
	reply := new(dns.Msg).SetReply(q)
	reply.Answer = []dns.RR{&dns.A{Hdr: dns.RR_Header{Name: "longttl.test.", Rrtype: dns.TypeA, Class: dns.ClassINET, Ttl: 300}}}
	next := sequence.NewChainWalker([]*sequence.ChainNode{{E: sequence.ExecutableFunc(func(_ context.Context, qc *query_context.Context) error {
		if qc.R() == nil {
			qc.SetResponse(reply.Copy())
		}
		return nil
	})}}, nil)

	for i := 0; i < 5; i++ {
		require.NoError(t, c.Exec(t.Context(), query_context.NewContext(q.Copy()), next))
	}
	v, _, ok := c.backend.Get(k)
	require.True(t, ok)

	interval := 10 * time.Second
	scheduled := c.refreshTotal.WithLabelValues("scheduled", "success")

	// Past 2*interval (20s) without queries, the hot entry must stay retained for its 300s TTL.
	c.prefetchOnce(v.storedTime.Add(30*time.Second), interval)
	c.hot.Lock()
	_, stillHot := c.hot.entries[k]
	c.hot.Unlock()
	require.True(t, stillHot)
	require.Zero(t, testutil.ToFloat64(scheduled))

	// Within interval+1s of expiration (290s elapsed, 10s left), scheduled prefetch must fire.
	c.prefetchOnce(v.storedTime.Add(290*time.Second), interval)
	require.Eventually(t, func() bool { return testutil.ToFloat64(scheduled) == 1 }, time.Second, 10*time.Millisecond)

	// Past ttl+interval without any new client queries, the idle hot entry must be evicted.
	c.prefetchOnce(v.storedTime.Add(320*time.Second), interval)
	c.hot.Lock()
	_, stillHot = c.hot.entries[k]
	c.hot.Unlock()
	require.False(t, stillHot)
}

func TestTimerPrefetchLongTTLRealLoop(t *testing.T) {
	c := NewCache(&Args{LazyCacheTTL: 60, PrefetchInterval: 1}, Opts{})
	defer c.Close()

	q := new(dns.Msg).SetQuestion("longloop.test.", dns.TypeA)
	reply := new(dns.Msg).SetReply(q)
	reply.Answer = []dns.RR{&dns.A{Hdr: dns.RR_Header{Name: "longloop.test.", Rrtype: dns.TypeA, Class: dns.ClassINET, Ttl: 4}}}
	next := sequence.NewChainWalker([]*sequence.ChainNode{{E: sequence.ExecutableFunc(func(_ context.Context, qc *query_context.Context) error {
		if qc.R() == nil {
			qc.SetResponse(reply.Copy())
		}
		return nil
	})}}, nil)

	for i := 0; i < 4; i++ {
		require.NoError(t, c.Exec(t.Context(), query_context.NewContext(q.Copy()), next))
	}

	// TTL (4s) > 2*PrefetchInterval (2s): with no further client queries, scheduled prefetch still fires before expiry.
	scheduled := c.refreshTotal.WithLabelValues("scheduled", "success")
	require.Eventually(t, func() bool { return testutil.ToFloat64(scheduled) >= 1 }, 5*time.Second, 20*time.Millisecond)
}
