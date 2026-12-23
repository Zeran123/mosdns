package cache

import (
	"context"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/IrineSistiana/mosdns/v5/pkg/query_context"
	"github.com/IrineSistiana/mosdns/v5/plugin/executable/sequence"
	"github.com/miekg/dns"
)

func TestRefreshHotAndExpired(t *testing.T) {
	for _, mode := range []string{"hot", "expired"} {
		t.Run(mode, func(t *testing.T) {
			c := NewCache(&Args{LazyCacheTTL: 600}, Opts{})
			defer c.Close()
			q := new(dns.Msg).SetQuestion("example.org.", dns.TypeA)
			k := key(getMsgKey(q))
			now := time.Now()
			exp := now.Add(5 * time.Second)
			if mode == "expired" {
				exp = now.Add(-time.Second)
			}
			reply := new(dns.Msg).SetReply(q)
			reply.Answer = []dns.RR{&dns.A{Hdr: dns.RR_Header{Name: "example.org.", Rrtype: dns.TypeA, Class: 1, Ttl: 100}}}
			original := &item{resp: reply, storedTime: exp.Add(-100 * time.Second), expirationTime: exp}
			c.backend.Store(k, original, now.Add(time.Minute))
			var attempts atomic.Int32
			forward := sequence.ExecutableFunc(func(ctx context.Context, qc *query_context.Context) error {
				if qc.R() != nil {
					return nil
				}
				if attempts.Add(1) == 1 {
					qc.SetResponse(new(dns.Msg).SetRcode(qc.Q(), dns.RcodeServerFailure))
					return nil
				}
				qc.SetResponse(reply.Copy())
				return nil
			})
			next := sequence.NewChainWalker([]*sequence.ChainNode{{E: forward}}, nil)
			for i := 0; i < 8; i++ {
				qc := query_context.NewContext(q.Copy())
				if err := c.Exec(context.Background(), qc, next); err != nil || qc.R() == nil || qc.R().Rcode != dns.RcodeSuccess {
					t.Fatalf("lookup failed: %v %v", err, qc.R())
				}
			}
			deadline := time.Now().Add(2 * time.Second)
			for time.Now().Before(deadline) {
				v, _, _ := c.backend.Get(k)
				if v != original {
					if v == nil || v.resp.Rcode != dns.RcodeSuccess || attempts.Load() != 2 {
						t.Fatalf("refresh replaced a valid answer on failure, attempts=%d", attempts.Load())
					}
					return
				}
				time.Sleep(time.Millisecond * 10)
			}
			t.Fatalf("refresh failed after %d attempts", attempts.Load())
		})
	}
}

func TestEvictStaleBeforeFresh(t *testing.T) {
	c := NewCache(&Args{Size: 128, LazyCacheTTL: 600}, Opts{})
	defer c.Close()
	// Find three actual DNS keys mapping to the same two-entry shard.
	var names []string
	for n := 0; len(names) < 3; n++ {
		name := strconv.Itoa(n) + ".example.org."
		k := key(getMsgKey(new(dns.Msg).SetQuestion(name, dns.TypeA)))
		if k.Sum()%64 == 0 {
			names = append(names, name)
		}
	}
	for i, name := range names {
		q := new(dns.Msg).SetQuestion(name, dns.TypeA)
		k := getMsgKey(q)
		r := new(dns.Msg).SetReply(q)
		r.Answer = []dns.RR{&dns.A{Hdr: dns.RR_Header{Name: name, Rrtype: dns.TypeA, Class: 1, Ttl: 60}}}
		saveRespToCache(k, r, c.backend, 600)
		if i == 1 {
			v, _, _ := c.backend.Get(key(k))
			v.expirationTime = time.Now().Add(-time.Second)
			c.backend.StoreWithFreshUntil(key(k), v, v.expirationTime, time.Now().Add(time.Minute))
		}
	}
	for i, name := range names {
		k := getMsgKey(new(dns.Msg).SetQuestion(name, dns.TypeA))
		if _, _, ok := c.backend.Get(key(k)); ok != (i != 1) {
			t.Fatalf("wrong victim, key %d present=%v", i, ok)
		}
	}
}
