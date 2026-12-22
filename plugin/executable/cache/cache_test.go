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
	"github.com/miekg/dns"
	"strconv"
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
		t.Fatal("client subnet queries must bypass the shared cache")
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
