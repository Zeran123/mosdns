package fastforward

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/IrineSistiana/mosdns/v5/pkg/query_context"
	"github.com/IrineSistiana/mosdns/v5/pkg/upstream"
	"github.com/miekg/dns"
)

func TestCircuitSkipsFailuresAndRecovers(t *testing.T) {
	var calls atomic.Int32
	q := new(dns.Msg).SetQuestion("example.org.", dns.TypeA)
	wire, _ := new(dns.Msg).SetReply(q).Pack()
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) <= 2 {
			http.Error(w, "unavailable", 503)
			return
		}
		w.Write(wire)
	}))
	defer srv.Close()
	f, err := NewForward(&Args{Upstreams: []UpstreamConfig{{Tag: "u", Addr: srv.URL, InsecureSkipVerify: true, FailureThreshold: 2, HealthCheckInterval: 1}}}, Opts{})
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	for i := 0; i < 2; i++ {
		if f.Exec(t.Context(), query_context.NewContext(q)) == nil {
			t.Fatal("failure not reported")
		}
	}
	if err := f.Exec(t.Context(), query_context.NewContext(q)); !errors.Is(err, upstream.ErrUnavailable) || calls.Load() != 2 {
		t.Fatalf("circuit did not skip: %v, %d calls", err, calls.Load())
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if f.Exec(t.Context(), query_context.NewContext(q)) == nil {
			if calls.Load() != 4 {
				t.Fatalf("got %d calls", calls.Load())
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("did not recover")
}

func TestCanceledRequestDoesNotTrip(t *testing.T) {
	u := newWrapper(UpstreamConfig{FailureThreshold: 1}, "test")
	if !u.reserve() {
		t.Fatal("healthy upstream skipped")
	}
	u.finish(false, context.Canceled)
	if !u.reserve() {
		t.Fatal("canceled request marked unhealthy")
	}
}

func TestRecoveryRamp(t *testing.T) {
	u := newWrapper(UpstreamConfig{FailureThreshold: 3}, "test")
	u.health.recovered = time.Now()
	if !u.reserve() || u.reserve() {
		t.Fatal("expected one in-flight query after recovery")
	}
	u.health.recovered = time.Now().Add(-time.Second)
	if !u.reserve() || u.reserve() {
		t.Fatal("expected two in-flight queries after one second")
	}
	u.finish(true, nil)
	u.finish(true, nil)
}
