package upstream

import (
	"context"
	"github.com/miekg/dns"
	"io"
	"net"
	"testing"
	"time"
)

func TestReuseSOCKSDialer(t *testing.T) {
	pool := new(DialerPool)
	opt := Opt{Socks5: "127.0.0.1:19608", Dialers: pool}
	a, err := opt.tcpDialer(new(net.Dialer))
	if err != nil {
		t.Fatal(err)
	}
	b, err := opt.tcpDialer(new(net.Dialer))
	if err != nil || a != b {
		t.Fatalf("proxy not reused: %v", err)
	}
	opt.BindToDevice = "wan"
	c, err := opt.tcpDialer(new(net.Dialer))
	if err != nil || c == a {
		t.Fatalf("route settings mixed: %v", err)
	}
}

func TestSOCKSHandshakeHasOwnDeadline(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	// A listener that accepts the connection but never finishes negotiation.
	go func() {
		if c, err := l.Accept(); err == nil {
			defer c.Close()
			io.Copy(io.Discard, c)
		}
	}()
	u, err := NewUpstream("tcp://192.0.2.1", Opt{Socks5: l.Addr().String()})
	if err != nil {
		t.Fatal(err)
	}
	defer u.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	start := time.Now()
	_, err = u.ExchangeContext(ctx, new(dns.Msg).SetQuestion("example.org.", dns.TypeA))
	if err == nil || ctx.Err() != nil || time.Since(start) > 4*time.Second {
		t.Fatalf("proxy deadline not applied: %v", err)
	}
}
