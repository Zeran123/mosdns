/*
 * Copyright (C) 2020-2022, IrineSistiana
 *
 * This file is part of mosdns.
 *
 * mosdns is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * mosdns is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */

package cache

import (
	"bytes"
	"context"
	"github.com/IrineSistiana/mosdns/v5/pkg/query_context"
	"github.com/IrineSistiana/mosdns/v5/plugin/executable/sequence"
	"github.com/miekg/dns"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestMsgKey(t *testing.T) {
	q := new(dns.Msg).SetQuestion("example.com.", dns.TypeA)
	k := getMsgKey(q)
	repeat := q.Copy()
	repeat.Id++
	if k == "" || getMsgKey(repeat) != k {
		t.Fatal("request IDs should share a cache entry")
	}

	caa := new(dns.Msg).SetQuestion("example.com.", dns.TypeCAA) // 257, same low byte as A
	chaos := q.Copy()
	chaos.Question[0].Qclass = dns.ClassCHAOS
	nonRecursive := q.Copy()
	nonRecursive.RecursionDesired = false
	for _, other := range []*dns.Msg{caa, chaos, nonRecursive, q.Copy().SetEdns0(1232, true)} {
		if getMsgKey(other) == k {
			t.Errorf("unexpected cache collision with %v", other)
		}
	}

	edns := q.Copy().SetEdns0(1232, false)
	if getMsgKey(edns) == "" {
		t.Fatal("plain EDNS should be cacheable")
	}
	edns.IsEdns0().Option = []dns.EDNS0{&dns.EDNS0_SUBNET{Code: dns.EDNS0SUBNET}}
	if getMsgKey(edns) != "" {
		t.Fatal("malformed client subnet must bypass the shared cache")
	}
}

func Test_cachePlugin_Dump(t *testing.T) {
	c := NewCache(&Args{Size: 16 * dumpBlockSize}, Opts{}) // Big enough to create dump fragments.

	resp := new(dns.Msg)
	resp.SetQuestion("test.", dns.TypeA)

	now := time.Now()
	hourLater := now.Add(time.Hour)
	v := &item{
		resp:           resp,
		storedTime:     now,
		expirationTime: hourLater,
	}

	// Fill the cache
	for i := 0; i < 32*dumpBlockSize; i++ {
		c.backend.Store(key(strconv.Itoa(i)), v, hourLater)
	}

	buf := new(bytes.Buffer)
	enw, err := c.writeDump(buf)
	if err != nil {
		t.Fatal(err)
	}
	enr, err := c.readDump(buf)
	if err != nil {
		t.Fatal(err)
	}

	if enw != enr {
		t.Fatalf("read err, wrote %d entries, read %d", enw, enr)
	}
}

func TestConcurrentMissAndRestore(t *testing.T) {
	c := NewCache(&Args{}, Opts{})
	defer c.Close()
	var calls atomic.Int32
	release := make(chan struct{})
	started := make(chan struct{})
	forward := sequence.ExecutableFunc(func(ctx context.Context, q *query_context.Context) error {
		if q.R() != nil {
			return nil
		}
		if calls.Add(1) == 1 {
			close(started)
		}
		<-release
		r := new(dns.Msg).SetReply(q.Q())
		r.Answer = []dns.RR{&dns.A{Hdr: dns.RR_Header{Name: "example.org.", Rrtype: dns.TypeA, Class: dns.ClassINET, Ttl: 300}, A: []byte{192, 0, 2, 1}}}
		q.SetResponse(r)
		return nil
	})
	next := sequence.NewChainWalker([]*sequence.ChainNode{{E: forward}}, nil)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		q := new(dns.Msg).SetQuestion("example.org.", dns.TypeA)
		if i%2 == 1 {
			q.Question[0].Name = "ExAmPle.org."
		}
		q.Id = uint16(i)
		wg.Add(1)
		go func() {
			defer wg.Done()
			qc := query_context.NewContext(q)
			if err := c.Exec(context.Background(), qc, next); err != nil {
				t.Error(err)
				return
			}
			if r := qc.R(); r == nil || r.Id != q.Id || r.Question[0] != q.Question[0] {
				t.Errorf("wrong reply for %v", q)
			}
		}()
	}
	<-started
	close(release)
	wg.Wait()
	if calls.Load() != 1 || c.updatedKey.Load() != 1 {
		t.Errorf("calls=%d updates=%d", calls.Load(), c.updatedKey.Load())
	}
	buf := new(bytes.Buffer)
	if _, err := c.writeDump(buf); err != nil {
		t.Fatal(err)
	}
	c.backend.Flush()
	if _, err := c.readDump(buf); err != nil {
		t.Fatal(err)
	}
	k := getMsgKey(new(dns.Msg).SetQuestion("example.org.", dns.TypeA))
	if r, _, _ := getRespFromCache(k, c.backend, false, 0); r == nil || r.Answer[0].Header().Ttl < 290 {
		t.Errorf("lost TTL after restore: %v", r)
	}
}

func TestSkippedWrite(t *testing.T) {
	c := NewCache(&Args{}, Opts{})
	defer c.Close()
	q := new(dns.Msg).SetQuestion("example.org.", dns.TypeA)
	qc := query_context.NewContext(q)
	qc.SetResponse(new(dns.Msg).SetReply(q))
	if err := c.Exec(context.Background(), qc, sequence.ChainWalker{}); err != nil {
		t.Fatal(err)
	}
	if c.updatedKey.Load() != 0 {
		t.Fatal("empty answer counted as a cache write")
	}
}

func TestNestedCacheMiss(t *testing.T) {
	c := NewCache(&Args{}, Opts{})
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	q := query_context.NewContext(new(dns.Msg).SetQuestion("example.org.", dns.TypeA))
	next := sequence.NewChainWalker([]*sequence.ChainNode{{RE: c}, {RE: sequence.ActionReject{Rcode: dns.RcodeNameError}}}, nil)
	if err := c.Exec(ctx, q, next); err != nil {
		t.Fatal(err)
	}
	if q.R() == nil || q.R().Rcode != dns.RcodeNameError || c.updatedKey.Load() != 1 {
		t.Fatalf("reply=%v writes=%d", q.R(), c.updatedKey.Load())
	}
}
