package fastforward

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/IrineSistiana/mosdns/v5/pkg/query_context"
	"github.com/miekg/dns"
)

func TestCancelOtherUpstreams(t *testing.T) {
	started, canceled := make(chan struct{}), make(chan struct{})
	slow := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-r.Context().Done()
		close(canceled)
	}))
	defer slow.Close()
	q := new(dns.Msg).SetQuestion("example.org.", dns.TypeA)
	answer, _ := new(dns.Msg).SetReply(q).Pack()
	var calls atomic.Int32
	fast := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		select {
		case <-started:
			w.Write(answer)
		case <-r.Context().Done():
		}
	}))
	defer fast.Close()
	f, err := NewForward(&Args{Concurrent: 3, Upstreams: []UpstreamConfig{
		{Addr: slow.URL, InsecureSkipVerify: true},
		{Addr: fast.URL, Tag: "a", InsecureSkipVerify: true},
		{Addr: fast.URL, Tag: "b", InsecureSkipVerify: true},
	}}, Opts{})
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	qc := query_context.NewContext(q)
	if err := f.Exec(ctx, qc); err != nil {
		t.Fatal(err)
	}
	select {
	case <-canceled:
	case <-time.After(time.Second):
		t.Error("slow HTTPS query still running")
	}
	if calls.Load() != 1 || qc.R().Id != q.Id {
		t.Errorf("calls=%d, reply=%v", calls.Load(), qc.R())
	}
}

func TestPreferValidDNSReply(t *testing.T) {
	q := new(dns.Msg).SetQuestion("example.org.", dns.TypeA)
	for _, want := range []int{dns.RcodeSuccess, dns.RcodeNameError, dns.RcodeServerFailure} {
		t.Run(dns.RcodeToString[want], func(t *testing.T) {
			first := make(chan struct{})
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				code := dns.RcodeServerFailure
				if r.URL.Path == "/second" {
					select {
					case <-first:
					case <-r.Context().Done():
						return
					}
					time.Sleep(20 * time.Millisecond)
					code = want
				} else {
					close(first)
				}
				msg, _ := new(dns.Msg).SetRcode(q, code).Pack()
				w.Write(msg)
			}))
			defer srv.Close()
			f, err := NewForward(&Args{Concurrent: 2, Upstreams: []UpstreamConfig{
				{Addr: srv.URL + "/first", InsecureSkipVerify: true},
				{Addr: srv.URL + "/second", InsecureSkipVerify: true},
			}}, Opts{})
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			qc := query_context.NewContext(q)
			if err := f.Exec(context.Background(), qc); err != nil {
				t.Fatal(err)
			}
			if got := qc.R().Rcode; got != want {
				t.Fatalf("got %d want %d", got, want)
			}
		})
	}
}
