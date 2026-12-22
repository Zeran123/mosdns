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
