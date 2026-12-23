package cache

import (
	"net"
	"strings"
	"testing"

	"github.com/miekg/dns"
)

func TestEDNSKeys(t *testing.T) {
	keyFor := func(opts ...dns.EDNS0) string {
		q := new(dns.Msg).SetQuestion("example.org.", dns.TypeA).SetEdns0(1232, false)
		q.IsEdns0().Option = opts
		return getMsgKey(q)
	}
	cookie := &dns.EDNS0_COOKIE{Code: dns.EDNS0COOKIE, Cookie: "0011223344556677"}
	other := &dns.EDNS0_COOKIE{Code: dns.EDNS0COOKIE, Cookie: "0011223344556688"}
	ecs := &dns.EDNS0_SUBNET{Code: dns.EDNS0SUBNET, Family: 1, Address: net.ParseIP("192.0.2.1"), SourceNetmask: 24}
	k := keyFor(ecs, cookie)
	if k == "" || k != keyFor(cookie, ecs) || k == keyFor(ecs, other) || k == keyFor(ecs) || k == keyFor(cookie) || strings.Contains(k, cookie.Cookie) {
		t.Fatal("cookie or ECS isolation failed")
	}
	ecs.Address = net.ParseIP("192.0.2.100")
	if k != keyFor(ecs, cookie) {
		t.Fatal("host bits split a subnet")
	}
	ecs.Address = net.ParseIP("192.0.3.1")
	if k == keyFor(ecs, cookie) {
		t.Fatal("different subnets shared a key")
	}
	ecs.Family = 2
	ecs.SourceNetmask = 56
	ecs.Address = net.ParseIP("2001:db8::1")
	if keyFor(ecs) == "" || keyFor(ecs) == keyFor() {
		t.Fatal("missing IPv6 subnet")
	}
	if keyFor(cookie, cookie) != "" || keyFor(ecs, ecs) != "" || keyFor(&dns.EDNS0_NSID{Code: dns.EDNS0NSID}) != "" {
		t.Fatal("unsupported options must bypass cache")
	}
}
