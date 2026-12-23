package fallback

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/IrineSistiana/mosdns/v5/pkg/query_context"
	"github.com/IrineSistiana/mosdns/v5/pkg/upstream"
	"github.com/IrineSistiana/mosdns/v5/plugin/executable/sequence"
	"github.com/miekg/dns"
	"go.uber.org/zap"
)

func TestUnavailableSkipsFallbackDelay(t *testing.T) {
	failed := sequence.ExecutableFunc(func(context.Context, *query_context.Context) error { return upstream.ErrUnavailable })
	f := fallback{primary: failed, secondary: failed, fastFallbackDuration: 10 * time.Second, logger: zap.NewNop()}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	qc := query_context.NewContext(new(dns.Msg).SetQuestion("example.org.", dns.TypeA))
	if err := f.doFallback(ctx, qc); !errors.Is(err, upstream.ErrUnavailable) {
		t.Fatalf("lost failure signal: %v", err)
	}
}
