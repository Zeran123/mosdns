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
	"crypto/sha256"
	"encoding/hex"
	"github.com/IrineSistiana/mosdns/v5/pkg/cache"
	"github.com/IrineSistiana/mosdns/v5/pkg/dnsutils"
	"github.com/IrineSistiana/mosdns/v5/pkg/utils"
	"github.com/miekg/dns"
	"golang.org/x/exp/constraints"
	"hash/maphash"
	"math/rand"
	"net/netip"
	"strconv"
	"sync/atomic"
	"time"
)

type key string

var seed = maphash.MakeSeed()

func (k key) Sum() uint64 {
	return maphash.String(seed, string(k))
}

// getMsgKey returns a string key for the query msg, or an empty
// string if query should not be cached.
func getMsgKey(q *dns.Msg) string {
	if q.Response || q.Opcode != dns.OpcodeQuery || len(q.Question) != 1 {
		return ""
	}

	const (
		adBit = 1 << iota
		cdBit
		doBit
		rdBit
		cookieBit
		ecsBit
	)

	b := byte(0)
	if q.RecursionDesired {
		b |= rdBit
	}
	// RFC 6840 5.7: The AD bit in a query as a signal
	// indicating that the requester understands and is interested in the
	// value of the AD bit in the response.
	if q.AuthenticatedData {
		b = b | adBit
	}
	if q.CheckingDisabled {
		b = b | cdBit
	}
	var cookie [sha256.Size]byte
	var subnet netip.Prefix
	if len(q.Extra) > 0 {
		opt, ok := q.Extra[0].(*dns.OPT)
		if len(q.Extra) != 1 || !ok || opt.Version() != 0 {
			return ""
		}
		if opt.Do() {
			b |= doBit
		}
		for _, option := range opt.Option {
			switch o := option.(type) {
			case *dns.EDNS0_COOKIE:
				raw, err := hex.DecodeString(o.Cookie)
				if b&cookieBit != 0 || err != nil || (len(raw) != 8 && (len(raw) < 16 || len(raw) > 40)) {
					return ""
				}
				// Keep the cookie itself out of the on-disk cache.
				cookie = sha256.Sum256(raw)
				b |= cookieBit
			case *dns.EDNS0_SUBNET:
				ip, ok := netip.AddrFromSlice(o.Address)
				if !ok || o.SourceScope != 0 || b&ecsBit != 0 {
					return ""
				}
				if o.Family == 1 {
					ip = ip.Unmap()
				}
				if !(o.Family == 1 && ip.Is4() || o.Family == 2 && ip.Is6()) {
					return ""
				}
				subnet = netip.PrefixFrom(ip, int(o.SourceNetmask)).Masked()
				if !subnet.IsValid() {
					return ""
				}
				b |= ecsBit
			default:
				return ""
			}
		}
	}

	// Keep keys UTF-8 safe for readers of the v1 dump format.
	question := q.Question[0]
	buf := make([]byte, 1, 1+5+1+5+1+len(question.Name))
	buf[0] = b
	if b&cookieBit != 0 {
		buf = hex.AppendEncode(buf, cookie[:])
	}
	if b&ecsBit != 0 {
		buf = subnet.AppendTo(buf)
		buf = append(buf, ';')
	}
	buf = strconv.AppendUint(buf, uint64(question.Qtype), 10)
	buf = append(buf, '/')
	buf = strconv.AppendUint(buf, uint64(question.Qclass), 10)
	buf = append(buf, '/')
	// Fold ASCII letters only. The question in the reply retains the client's case.
	for i := 0; i < len(question.Name); i++ {
		ch := question.Name[i]
		if ch >= 'A' && ch <= 'Z' {
			ch += 'a' - 'A'
		}
		buf = append(buf, ch)
	}
	return utils.BytesToStringUnsafe(buf)
}

type item struct {
	staleUntil     time.Time
	retryAfter     atomic.Int64
	freshHits      atomic.Uint32
	hotHits        atomic.Uint32
	refreshing     atomic.Bool
	resp           *dns.Msg
	storedTime     time.Time
	expirationTime time.Time
}

func copyNoOpt(m *dns.Msg) *dns.Msg {
	if m == nil {
		return nil
	}

	m2 := new(dns.Msg)
	m2.MsgHdr = m.MsgHdr
	m2.Compress = m.Compress

	if len(m.Question) > 0 {
		m2.Question = make([]dns.Question, len(m.Question))
		copy(m2.Question, m.Question)
	}

	lenExtra := len(m.Extra)
	for _, r := range m.Extra {
		if r.Header().Rrtype == dns.TypeOPT {
			lenExtra--
		}
	}

	s := make([]dns.RR, len(m.Answer)+len(m.Ns)+lenExtra)
	m2.Answer, s = s[:0:len(m.Answer)], s[len(m.Answer):]
	m2.Ns, s = s[:0:len(m.Ns)], s[len(m.Ns):]
	m2.Extra = s[:0:lenExtra]

	for _, r := range m.Answer {
		m2.Answer = append(m2.Answer, dns.Copy(r))
	}
	for _, r := range m.Ns {
		m2.Ns = append(m2.Ns, dns.Copy(r))
	}

	for _, r := range m.Extra {
		if r.Header().Rrtype == dns.TypeOPT {
			continue
		}
		m2.Extra = append(m2.Extra, dns.Copy(r))
	}
	return m2
}

// shuffle A/AAAA records in m.
func shuffleIP(m *dns.Msg) {
	ans := m.Answer

	// Find out where the a/aaaa records start. Usually is at the suffix.
	ipStart := len(ans) - 1
	for i := len(ans) - 1; i >= 0; i-- {
		switch ans[i].Header().Rrtype {
		case dns.TypeA, dns.TypeAAAA:
			ipStart = i
			continue
		}
		break
	}

	// Shuffle the ip suffix.
	if ipStart >= 0 {
		ips := ans[ipStart:]
		rand.Shuffle(len(ips), func(i, j int) {
			ips[i], ips[j] = ips[j], ips[i]
		})
	}
}

func min[T constraints.Ordered](a, b T) T {
	if a < b {
		return a
	}
	return b
}

// getRespFromCache returns the cached response from cache.
// The ttl of returned msg will be changed properly.
// Returned bool indicates whether this response is hit by lazy cache.
// The last value is the matched entry, or nil for a miss.
// Note: Caller SHOULD change the msg id because it's not same as query's.
func getRespFromCache(msgKey string, backend *cache.Cache[key, *item], lazyCacheEnabled bool, lazyTtl int) (*dns.Msg, bool, *item) {
	// Lookup cache
	v, _, _ := backend.Get(key(msgKey))

	// Cache hit
	if v != nil {
		now := time.Now()

		// Not expired.
		if now.Before(v.expirationTime) {
			r := v.resp.Copy()
			dnsutils.SubtractTTL(r, uint32(now.Sub(v.storedTime).Seconds()))
			return r, false, v
		}

		// Msg expired but cache isn't. This is a lazy cache enabled entry.
		// If lazy cache is enabled, return the response.
		if lazyCacheEnabled && (v.staleUntil.IsZero() || now.Before(v.staleUntil)) {
			r := v.resp.Copy()
			dnsutils.SetTTL(r, uint32(lazyTtl))
			return r, true, v
		}
	}

	// cache miss
	return nil, false, nil
}

// save returns true when the response was cached.
func (c *Cache) save(msgKey string, r *dns.Msg) bool {
	return c.saveWithHistory(msgKey, r, nil)
}

func (c *Cache) saveWithHistory(msgKey string, r *dns.Msg, old *item) bool {
	if r.Truncated {
		return false
	}

	var msgTtl time.Duration
	var cacheTtl time.Duration
	switch r.Rcode {
	case dns.RcodeNameError:
		msgTtl = time.Second * 30
		cacheTtl = msgTtl
	case dns.RcodeServerFailure:
		msgTtl = time.Second * 5
		cacheTtl = msgTtl
	case dns.RcodeSuccess:
		minTTL := dnsutils.GetMinimalTTL(r)
		if len(r.Answer) == 0 { // Empty answer. Set ttl between 0~300.
			const maxEmtpyAnswerTtl = 300
			msgTtl = time.Duration(min(minTTL, maxEmtpyAnswerTtl)) * time.Second
			cacheTtl = msgTtl
		} else {
			msgTtl = time.Duration(minTTL) * time.Second
			// Lazy caching may extend retention, never shorten a fresh answer.
			cacheTtl = msgTtl
			if lazy := time.Duration(c.args.LazyCacheTTL) * time.Second; lazy > msgTtl {
				cacheTtl = lazy
			}
		}
	}
	if msgTtl <= 0 || cacheTtl <= 0 {
		return false
	}

	now := time.Now()
	v := &item{
		resp:           copyNoOpt(r),
		storedTime:     now,
		expirationTime: now.Add(msgTtl),
	}
	// Scheduled popularity spans refreshes, while fresh hits belong to one TTL.
	if old != nil && c.args.PrefetchInterval > 0 && r.Rcode == dns.RcodeSuccess && len(r.Answer) > 0 {
		v.hotHits.Store(old.hotHits.Load())
	}
	c.store(key(msgKey), v, now.Add(cacheTtl))
	return true
}

// Keep the original deadline for normal lazy hits and on-disk dumps.
// Only positive answers may be kept longer for use on upstream failure.
func (c *Cache) store(k key, v *item, until time.Time) {
	if c.args.LazyCacheTTL > 0 && c.args.StaleGrace > 0 && v.resp.Rcode == dns.RcodeSuccess && len(v.resp.Answer) > 0 {
		v.staleUntil = until
		until = until.Add(time.Duration(c.args.StaleGrace) * time.Second)
	}
	c.backend.StoreWithFreshUntil(k, v, v.expirationTime, until)
}
