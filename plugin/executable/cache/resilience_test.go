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
