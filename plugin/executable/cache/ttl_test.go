package cache

import (
	"testing"
	"time"

	"github.com/miekg/dns"
)

func TestLazyCachePreservesFreshLifetime(t *testing.T) {
	c := NewCache(&Args{}, Opts{})
	defer c.Close()
	r := new(dns.Msg).SetReply(new(dns.Msg).SetQuestion("example.org.", dns.TypeA))
	r.Answer = []dns.RR{&dns.A{Hdr: dns.RR_Header{Name: "example.org.", Rrtype: dns.TypeA, Class: dns.ClassINET, Ttl: 60}}}
	for _, lazy := range []int{0, 2, 120} {
		c.args.LazyCacheTTL = lazy
		c.save("q", r)
		item, expires, ok := c.backend.Get("q")
		if !ok || expires.Before(item.expirationTime) || lazy == 120 && expires.Sub(item.storedTime) != 120*time.Second {
			t.Fatalf("wrong cache expiration for lazy lifetime %d", lazy)
		}
	}
}
