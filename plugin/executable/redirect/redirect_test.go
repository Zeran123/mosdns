package redirect

import (
	"testing"

	"github.com/IrineSistiana/mosdns/v5/coremain"
)

func TestInitRegistersRedirect(t *testing.T) {
	bp := coremain.NewBP("redirect", coremain.NewTestMosdnsWithPlugins(nil))
	p, err := Init(bp, &Args{Rules: []string{"source.test example.org"}})
	if err != nil {
		t.Fatal(err)
	}
	if r, ok := p.(*Redirect); !ok || r == nil || r.Len() != 1 {
		t.Fatalf("missing redirect plugin: %v", p)
	}
}
