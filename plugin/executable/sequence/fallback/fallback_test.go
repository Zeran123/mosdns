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

func TestFallbackReplies(t *testing.T) {
	q := new(dns.Msg).SetQuestion("missing.example.", dns.TypeA)
	nx := new(dns.Msg).SetRcode(q, dns.RcodeNameError)
	refused := new(dns.Msg).SetRcode(q, dns.RcodeRefused)
	for _, tc := range []struct {
		name            string
		primary         *dns.Msg
		err             error
		secondary, want *dns.Msg
	}{
		{"primary NXDOMAIN", nx, nil, refused, nx},
		{"primary REFUSED", refused, nil, nx, refused},
		{"empty primary", nil, nil, nx, nx},
		{"primary error overrides reply", refused, errors.New("failed"), nx, nx},
		{"both empty", nil, nil, nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			called := make(chan struct{})
			f := fallback{
				logger:               zap.NewNop(),
				fastFallbackDuration: time.Minute,
				primary: sequence.ExecutableFunc(func(_ context.Context, c *query_context.Context) error {
					c.SetResponse(tc.primary)
					return tc.err
				}),
				secondary: sequence.ExecutableFunc(func(_ context.Context, c *query_context.Context) error {
					close(called)
					c.SetResponse(tc.secondary)
					return nil
				}),
			}
			c := query_context.NewContext(q)
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			err := f.doFallback(ctx, c)
			if ctx.Err() != nil || (err != nil) != (tc.want == nil) || c.R() != tc.want {
				t.Fatalf("got reply %v, error %v, want reply %v", c.R(), err, tc.want)
			}
			if tc.want == tc.primary && tc.want != nil {
				select {
				case <-called:
					t.Fatal("unexpected secondary query")
				default:
				}
			}
		})
	}
}
