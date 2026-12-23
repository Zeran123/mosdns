package upstream

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/IrineSistiana/mosdns/v5/pkg/utils"
	"github.com/miekg/dns"
	"github.com/quic-go/quic-go/http3"
)

func TestHTTP3DialAddr(t *testing.T) {
	cert, err := utils.GenerateCertificate("resolver.test")
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(leaf)
	conn, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	srv := &http3.Server{TLSConfig: &tls.Config{Certificates: []tls.Certificate{cert}}, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := base64.RawURLEncoding.DecodeString(r.URL.Query().Get("dns"))
		q := new(dns.Msg)
		if r.ProtoMajor != 3 || r.URL.Path != "/dns-query" || err != nil || q.Unpack(raw) != nil || q.Id != 0 {
			http.Error(w, "invalid HTTP/3 DNS query", 400)
			return
		}
		wire, err := new(dns.Msg).SetReply(q).Pack()
		if err != nil {
			t.Error(err)
			return
		}
		w.Header().Set("Content-Type", "application/dns-message")
		w.Write(wire)
	})}
	go srv.Serve(conn)
	defer srv.Close()
	u, err := NewUpstream("https://resolver.test/dns-query", Opt{DialAddr: conn.LocalAddr().String(), EnableHTTP3: true, TLSConfig: &tls.Config{RootCAs: roots}})
	if err != nil {
		t.Fatal(err)
	}
	defer u.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for _, typ := range []uint16{dns.TypeA, dns.TypeAAAA} {
		q := new(dns.Msg).SetQuestion("example.org.", typ)
		q.Id = typ
		r, err := u.ExchangeContext(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		if !r.Response || r.Id != q.Id || len(r.Question) != 1 || r.Question[0] != q.Question[0] {
			t.Fatalf("unexpected response: %v", r)
		}
	}
}
