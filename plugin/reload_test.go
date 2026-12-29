package plugin

import (
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/IrineSistiana/mosdns/v5/coremain"
	"github.com/IrineSistiana/mosdns/v5/pkg/query_context"
	"github.com/IrineSistiana/mosdns/v5/plugin/executable/sequence"
	"github.com/miekg/dns"
)

func TestReloadRules(t *testing.T) {
	dir := t.TempDir()
	write := func(tag, data string) string {
		path := filepath.Join(dir, tag)
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	cfg := &coremain.Config{}
	for tag, data := range map[string]string{
		"domain_set": "fixed.test", "ip_set": "192.0.2.9", "hosts": "local.test 192.0.2.1",
		"redirect": "alias.test local.test", "arbitrary": "zone.test. IN A 192.0.2.9",
	} {
		args := map[string]any{"files": []string{write(tag, data)}}
		if tag == "hosts" {
			args["entries"] = []string{"fixed.test 192.0.2.5"}
		}
		cfg.Plugins = append(cfg.Plugins, coremain.PluginConfig{Tag: tag, Type: tag, Args: args})
	}
	cfg.Plugins = append(cfg.Plugins,
		coremain.PluginConfig{Tag: "names", Type: "domain_set", Args: map[string]any{"sets": []string{"domain_set"}}},
		coremain.PluginConfig{Tag: "nets", Type: "ip_set", Args: map[string]any{"sets": []string{"ip_set"}}},
		coremain.PluginConfig{Tag: "resolve", Type: "sequence", Args: &sequence.Args{
			{Matches: []string{"qname $names"}, Exec: "reject 3"},
			{Exec: "$redirect"}, {Exec: "$hosts"}, {Exec: "$arbitrary"},
			{Matches: []string{"resp_ip $nets"}, Exec: "reject 5"},
		}})
	m, err := coremain.NewMosdns(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer m.CloseWithErr(nil)
	s := m.GetPlugin("resolve").(*sequence.Sequence)
	check := func(name string, code int, ip string) {
		c := query_context.NewContext(new(dns.Msg).SetQuestion(name+".test.", dns.TypeA))
		if err := s.Exec(t.Context(), c); err != nil {
			t.Error(err)
			return
		}
		r := c.R()
		var got string
		if r != nil {
			for _, rr := range r.Answer {
				if a, ok := rr.(*dns.A); ok {
					got = a.A.String()
				}
			}
		}
		if r == nil || r.Rcode != code || got != ip {
			t.Errorf("%s: expected %d %s, got %v", name, code, ip, r)
		}
	}
	reload := func(tag, data string, entries int) {
		write(tag, data)
		w := httptest.NewRecorder()
		m.GetAPIRouter().ServeHTTP(w, httptest.NewRequest("POST", "/plugins/"+tag+"/reload", nil))
		var result struct{ Entries *int }
		if entries < 0 && w.Code == 500 {
			return
		}
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &result) != nil || result.Entries == nil || *result.Entries != entries {
			t.Fatalf("%s: %d %s", tag, w.Code, w.Body)
		}
	}
	check("fixed", 3, "")
	check("zone", 5, "")
	check("alias", 0, "192.0.2.1")
	reload("domain_set", "blocked.test", 1)
	check("fixed", 0, "192.0.2.5")
	check("blocked", 3, "")
	reload("ip_set", "192.0.2.8", 1)
	check("zone", 0, "192.0.2.9")
	reload("arbitrary", "zone.test. IN A 192.0.2.8", 1)
	check("zone", 5, "")
	reload("hosts", "local.test 192.0.2.2", 2)
	check("alias", 0, "192.0.2.2")
	reload("redirect", "alias.test fixed.test", 1)
	check("alias", 0, "192.0.2.5")
	reload("hosts", "local.test 192.0.2.3\nbad invalid-ip", -1)
	check("local", 0, "192.0.2.2")
	reload("domain_set", "fixed.test", 1)
	check("fixed", 3, "")
	reload("domain_set", "", 0)
	check("fixed", 0, "192.0.2.5")
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 200 {
			check("alias", 0, "192.0.2.5")
		}
	})
	defer wg.Wait()
	for range 10 {
		reload("hosts", "local.test 192.0.2.4", 2)
	}
}
