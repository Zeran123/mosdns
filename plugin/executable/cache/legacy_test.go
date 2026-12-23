package cache

import (
	"bytes"
	"encoding/binary"
	"testing"
	"time"

	"github.com/klauspost/compress/gzip"
	"github.com/miekg/dns"
	"google.golang.org/protobuf/proto"
)

func TestReadLegacyDump(t *testing.T) {
	q := new(dns.Msg).SetQuestion("example.org.", dns.TypeCAA)
	q.SetEdns0(1232, true)
	r := new(dns.Msg).SetReply(q)
	r.Answer = []dns.RR{&dns.CAA{Hdr: dns.RR_Header{Name: "example.org.", Rrtype: dns.TypeCAA, Class: 1, Ttl: 300}, Tag: "issue", Value: "ca.example"}}
	wire, err := r.Pack()
	if err != nil {
		t.Fatal(err)
	}
	expires := time.Now().Unix() + 200
	block, err := proto.Marshal(&CacheDumpBlock{Entries: []*CachedEntry{{
		Key: append([]byte{4, 0, 1, 12}, "example.org."...), Msg: wire, CacheExpirationTime: expires, MsgExpirationTime: expires,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	for _, header := range []string{"mosdns_cache_v1", "mosdns_cache_v2", "mosdns_cache_v3"} {
		t.Run(header, func(t *testing.T) {
			var buf bytes.Buffer
			gz := gzip.NewWriter(&buf)
			gz.Name = header
			if err := binary.Write(gz, binary.BigEndian, uint64(len(block))); err != nil {
				t.Fatal(err)
			}
			if _, err := gz.Write(block); err != nil {
				t.Fatal(err)
			}
			if err := gz.Close(); err != nil {
				t.Fatal(err)
			}
			c := NewCache(&Args{}, Opts{})
			defer c.Close()
			_, err := c.readDump(&buf)
			if header == "mosdns_cache_v3" {
				if err == nil {
					t.Fatal("accepted unknown version")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			got, _, _ := getRespFromCache(getMsgKey(q), c.backend, false, 0)
			if got == nil || got.Answer[0].Header().Ttl < 195 || got.Answer[0].Header().Ttl > 201 {
				t.Fatalf("missing or expired CAA: %v", got)
			}
			a := q.Copy()
			a.Question[0].Qtype = dns.TypeA
			if _, _, ok := c.backend.Get(key(getMsgKey(a))); ok {
				t.Fatal("CAA loaded as A")
			}
		})
	}
}
