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
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/IrineSistiana/mosdns/v5/coremain"
	"github.com/IrineSistiana/mosdns/v5/pkg/cache"
	"github.com/IrineSistiana/mosdns/v5/pkg/dnsutils"
	"github.com/IrineSistiana/mosdns/v5/pkg/pool"
	"github.com/IrineSistiana/mosdns/v5/pkg/query_context"
	"github.com/IrineSistiana/mosdns/v5/pkg/upstream"
	"github.com/IrineSistiana/mosdns/v5/pkg/utils"
	"github.com/IrineSistiana/mosdns/v5/plugin/executable/sequence"
	"github.com/go-chi/chi/v5"
	"github.com/klauspost/compress/gzip"
	"github.com/miekg/dns"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

const (
	PluginType = "cache"
)

func init() {
	coremain.RegNewPluginFunc(PluginType, Init, func() any { return new(Args) })
	sequence.MustRegExecQuickSetup(PluginType, quickSetupCache)
}

const (
	defaultLazyUpdateTimeout = time.Second * 5
	expiredMsgTtl            = 5

	minimumChangesToDump   = 1024
	dumpHeader             = "mosdns_cache_v1"
	dumpBlockSize          = 128
	dumpMaximumBlockLength = 1 << 20 // 1M block. 8kb pre entry. Should be enough.
)

var _ sequence.RecursiveExecutable = (*Cache)(nil)

// Shared across cache instances. Acquire before copying the query or starting a worker.
var refreshSlots = make(chan struct{}, 16)

type Args struct {
	PrefetchInterval int    `yaml:"prefetch_interval"`
	PrefetchTopN     int    `yaml:"prefetch_top_n"`
	StaleGrace       int    `yaml:"stale_grace"`
	Size             int    `yaml:"size"`
	LazyCacheTTL     int    `yaml:"lazy_cache_ttl"`
	DumpFile         string `yaml:"dump_file"`
	DumpInterval     int    `yaml:"dump_interval"`
}

func (a *Args) init() {
	utils.SetDefaultUnsignNum(&a.PrefetchTopN, 16)
	if a.LazyCacheTTL > 0 {
		utils.SetDefaultNum(&a.StaleGrace, 300)
	}
	utils.SetDefaultUnsignNum(&a.Size, 1024)
	utils.SetDefaultUnsignNum(&a.DumpInterval, 600)
}

type pendingQuery struct {
	owner uint32
	done  chan struct{}
}

type Cache struct {
	hot  hotSet
	args *Args

	logger      *zap.Logger
	backend     *cache.Cache[key, *item]
	refreshCtx  context.Context
	stopRefresh context.CancelFunc
	pending     sync.Map // msgKey -> pendingQuery
	updatedKey  atomic.Uint64

	queryTotal    prometheus.Counter
	hitTotal      prometheus.Counter
	lazyHitTotal  prometheus.Counter
	freshHitTotal prometheus.Counter
	refreshTotal  *prometheus.CounterVec
	size          prometheus.GaugeFunc
}

func Init(bp *coremain.BP, args any) (any, error) {
	c := NewCache(args.(*Args), Opts{
		Logger:     bp.L(),
		MetricsTag: bp.Tag(),
	})

	if err := c.RegMetricsTo(prometheus.WrapRegistererWithPrefix(PluginType+"_", bp.M().GetMetricsReg())); err != nil {
		return nil, fmt.Errorf("failed to register metrics, %w", err)
	}
	bp.RegAPI(c.Api())
	return c, nil
}

// QuickSetup format: [size]
// default is 1024. If size is < 1024, 1024 will be used.
func quickSetupCache(bq sequence.BQ, s string) (any, error) {
	size := 0
	if len(s) > 0 {
		i, err := strconv.Atoi(s)
		if err != nil {
			return nil, fmt.Errorf("invalid size, %w", err)
		}
		size = i
	}
	// Don't register metrics in quick setup.
	return NewCache(&Args{Size: size}, Opts{Logger: bq.L()}), nil
}

type Opts struct {
	Logger     *zap.Logger
	MetricsTag string
}

func NewCache(args *Args, opts Opts) *Cache {
	args.init()

	logger := opts.Logger
	if logger == nil {
		logger = zap.NewNop()
	}

	backend := cache.New[key, *item](cache.Opts{Size: args.Size})
	lb := map[string]string{"tag": opts.MetricsTag}
	refreshCtx, stopRefresh := context.WithCancel(context.Background())
	p := &Cache{
		args:        args,
		logger:      logger,
		backend:     backend,
		refreshCtx:  refreshCtx,
		stopRefresh: stopRefresh,

		queryTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name:        "query_total",
			Help:        "The total number of processed queries",
			ConstLabels: lb,
		}),
		hitTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name:        "hit_total",
			Help:        "The total number of queries that hit the cache",
			ConstLabels: lb,
		}),
		lazyHitTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name:        "lazy_hit_total",
			Help:        "The total number of queries that hit the expired cache",
			ConstLabels: lb,
		}),
		freshHitTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "fresh_hit_total", Help: "Queries served from unexpired entries", ConstLabels: lb,
		}),
		refreshTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "refresh_total", Help: "Background refresh attempts by trigger and result", ConstLabels: lb,
		}, []string{"trigger", "result"}),
		size: prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name:        "size_current",
			Help:        "Current cache size in records",
			ConstLabels: lb,
		}, func() float64 {
			return float64(backend.Len())
		}),
	}

	if err := p.loadDump(); err != nil {
		p.logger.Error("failed to load cache dump", zap.Error(err))
	}
	if args.PrefetchInterval > 0 {
		p.hot.entries = make(map[key]*hotQuery)
		go p.prefetchLoop()
	}
	p.startDumpLoop()

	return p
}

func (c *Cache) RegMetricsTo(r prometheus.Registerer) error {
	for _, collector := range [...]prometheus.Collector{c.queryTotal, c.hitTotal, c.lazyHitTotal, c.freshHitTotal, c.refreshTotal, c.size} {
		if err := r.Register(collector); err != nil {
			return err
		}
	}
	return nil
}

func (c *Cache) Exec(ctx context.Context, qCtx *query_context.Context, next sequence.ChainWalker) error {
	c.queryTotal.Inc()
	q := qCtx.Q()

	msgKey := getMsgKey(q)
	if len(msgKey) == 0 { // skip cache
		return next.ExecNext(ctx, qCtx)
	}

	cachedResp, lazyHit, refresh := getRespFromCache(msgKey, c.backend, c.args.LazyCacheTTL > 0, expiredMsgTtl)
	if cachedResp == nil {
		// Wait for the first lookup, but always run each caller's own chain.
		done := make(chan struct{})
		if active, loaded := c.pending.LoadOrStore(msgKey, pendingQuery{qCtx.Id(), done}); loaded {
			pending := active.(pendingQuery)
			if pending.owner == qCtx.Id() {
				// A nested sequence reached the same cache. The outer call will store the reply.
				return next.ExecNext(ctx, qCtx)
			}
			select {
			case <-pending.done:
			case <-ctx.Done():
				return ctx.Err()
			}
		} else {
			defer func() {
				c.pending.Delete(msgKey)
				close(done)
			}()
		}
		// A lookup may have completed between the initial miss and LoadOrStore.
		cachedResp, lazyHit, refresh = getRespFromCache(msgKey, c.backend, c.args.LazyCacheTTL > 0, expiredMsgTtl)
	}
	if cachedResp != nil {
		if lazyHit {
			c.lazyHitTotal.Inc()
			c.schedule(key(msgKey), refresh, qCtx, next, "lazy")
		} else {
			c.freshHitTotal.Inc()
			if len(cachedResp.Answer) > 0 && (c.args.LazyCacheTTL > 0 || c.args.PrefetchInterval > 0) {
				if hits := refresh.hits.Add(1); hits >= 3 {
					if c.args.PrefetchInterval > 0 {
						c.trackHot(key(msgKey), hits, qCtx, next)
					}
					if c.args.LazyCacheTTL > 0 && time.Until(refresh.expirationTime) <= min(refresh.expirationTime.Sub(refresh.storedTime)/10, 30*time.Second) {
						c.schedule(key(msgKey), refresh, qCtx, next, "prefetch")
					}
				}
			}
		}
		c.hitTotal.Inc()
		cachedResp.Id = q.Id // change msg id
		if len(cachedResp.Question) == 1 {
			cachedResp.Question[0].Name = q.Question[0].Name
		}
		shuffleIP(cachedResp)
		qCtx.SetResponse(cachedResp)
	}

	err := next.ExecNext(ctx, qCtx)

	r := qCtx.R()
	if cachedResp == nil && c.args.StaleGrace > 0 && (err != nil || r != nil && r.Rcode == dns.RcodeServerFailure) {
		if v, expires, ok := c.backend.Get(key(msgKey)); ok && !v.staleUntil.IsZero() && !time.Now().Before(v.staleUntil) {
			stale := v.resp.Copy()
			stale.Id = q.Id
			stale.Question = append([]dns.Question(nil), q.Question...)
			dnsutils.SetTTL(stale, min(uint32(expiredMsgTtl), uint32(max(0, time.Until(expires)/time.Second))))
			qCtx.SetResponse(stale)
			c.hitTotal.Inc()
			c.lazyHitTotal.Inc()
			return nil
		}
	}
	if err == nil && r != nil && r != cachedResp && c.save(msgKey, r) {
		c.updatedKey.Add(1)
	}
	return err
}

func (c *Cache) schedule(k key, old *item, q *query_context.Context, next sequence.ChainWalker, trigger string) {
	if time.Now().UnixNano() < old.retryAfter.Load() || !old.refreshing.CompareAndSwap(false, true) {
		return
	}
	select {
	case refreshSlots <- struct{}{}:
		go c.refresh(k, old, q.Copy(), next, trigger)
	default:
		old.refreshing.Store(false)
		c.refreshTotal.WithLabelValues(trigger, "skipped").Inc()
	}
}

// A refresh owns a copy of the query. Each retry starts with an untouched chain.
func (c *Cache) refresh(k key, old *item, q *query_context.Context, next sequence.ChainWalker, trigger string) {
	defer func() { old.refreshing.Store(false); <-refreshSlots }()
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			base := time.Duration(1<<attempt) * 100 * time.Millisecond
			delay := base/2 + rand.N(base)
			select {
			case <-c.refreshCtx.Done():
				return
			case <-time.After(delay):
			}
		}
		if current, _, _ := c.backend.Get(k); current != old || c.refreshCtx.Err() != nil {
			return
		}
		qc := q.Copy()
		qc.SetResponse(nil)
		ctx, cancel := context.WithTimeout(c.refreshCtx, defaultLazyUpdateTimeout)
		err := next.ExecNext(ctx, qc)
		cancel()
		if current, _, _ := c.backend.Get(k); current != old || c.refreshCtx.Err() != nil {
			return
		}
		r := qc.R()
		if err == nil && r != nil && r.Rcode != dns.RcodeServerFailure && c.save(string(k), r) {
			c.updatedKey.Add(1)
			c.refreshTotal.WithLabelValues(trigger, "success").Inc()
			return
		}
		c.refreshTotal.WithLabelValues(trigger, "failure").Inc()
		if errors.Is(err, upstream.ErrUnavailable) {
			old.retryAfter.Store(time.Now().Add(2*time.Second + rand.N(3*time.Second)).UnixNano())
			return
		}
	}
	old.retryAfter.Store(time.Now().Add(time.Second + rand.N(time.Second)).UnixNano())
	c.logger.Warn("cache refresh failed after three attempts", q.InfoField())
}

func (c *Cache) Close() error {
	c.stopRefresh()
	if err := c.dumpCache(); err != nil {
		c.logger.Error("failed to dump cache", zap.Error(err))
	}
	return c.backend.Close()
}

func (c *Cache) loadDump() error {
	if len(c.args.DumpFile) == 0 {
		return nil
	}
	f, err := os.Open(c.args.DumpFile)
	if err != nil {
		return err
	}
	defer f.Close()
	en, err := c.readDump(f)
	if err != nil {
		return err
	}
	c.logger.Info("cache dump loaded", zap.Int("entries", en))
	return nil
}

// startDumpLoop starts a dump loop in another goroutine. It does not block.
func (c *Cache) startDumpLoop() {
	if len(c.args.DumpFile) == 0 {
		return
	}
	go func() {
		ticker := time.NewTicker(time.Duration(c.args.DumpInterval) * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				// Check if we have enough changes to dump.
				keyUpdated := c.updatedKey.Swap(0)
				if keyUpdated < minimumChangesToDump { // Nop.
					c.updatedKey.Add(keyUpdated)
					continue
				}

				if err := c.dumpCache(); err != nil {
					c.logger.Error("dump cache", zap.Error(err))
				}
			case <-c.refreshCtx.Done():
				return
			}
		}
	}()
}

func (c *Cache) dumpCache() error {
	if len(c.args.DumpFile) == 0 {
		return nil
	}

	f, err := os.Create(c.args.DumpFile)
	if err != nil {
		return err
	}
	defer f.Close()

	en, err := c.writeDump(f)
	if err != nil {
		return fmt.Errorf("failed to write dump, %w", err)
	}
	c.logger.Info("cache dumped", zap.Int("entries", en))
	return nil
}

func (c *Cache) Api() *chi.Mux {
	r := chi.NewRouter()
	r.Get("/flush", func(w http.ResponseWriter, req *http.Request) {
		c.backend.Flush()
	})
	r.Get("/dump", func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("content-type", "application/octet-stream")
		_, err := c.writeDump(w)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
	})
	r.Post("/load_dump", func(w http.ResponseWriter, req *http.Request) {
		if _, err := c.readDump(req.Body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	return r
}

func (c *Cache) writeDump(w io.Writer) (int, error) {
	en := 0

	gw, _ := gzip.NewWriterLevel(w, gzip.BestSpeed)
	gw.Name = dumpHeader

	block := new(CacheDumpBlock)
	writeBlock := func() error {
		b, err := proto.Marshal(block)
		if err != nil {
			return fmt.Errorf("failed to marshal protobuf, %w", err)
		}

		l := make([]byte, 8)
		binary.BigEndian.PutUint64(l, uint64(len(b)))
		_, err = gw.Write(l)
		if err != nil {
			return fmt.Errorf("failed to write header, %w", err)
		}
		_, err = gw.Write(b)
		if err != nil {
			return fmt.Errorf("failed to write data, %w", err)
		}

		en += len(block.GetEntries())
		block.Reset()
		return nil
	}

	now := time.Now()
	rangeFunc := func(k key, v *item, cacheExpirationTime time.Time) error {
		if !v.staleUntil.IsZero() {
			cacheExpirationTime = v.staleUntil
		}
		if cacheExpirationTime.Before(now) {
			return nil
		}
		msg, err := v.resp.Pack()
		if err != nil {
			return fmt.Errorf("failed to pack msg, %w", err)
		}
		e := &CachedEntry{
			Key:                 []byte(k),
			CacheExpirationTime: cacheExpirationTime.Unix(),
			MsgExpirationTime:   v.expirationTime.Unix(),
			MsgStoredTime:       v.storedTime.Unix(),
			Msg:                 msg,
		}
		block.Entries = append(block.Entries, e)

		// Block is big enough for a write operation.
		if len(block.Entries) >= dumpBlockSize {
			return writeBlock()
		}
		return nil
	}
	if err := c.backend.Range(rangeFunc); err != nil {
		return en, err
	}

	if len(block.GetEntries()) > 0 {
		if err := writeBlock(); err != nil {
			return en, err
		}
	}
	return en, gw.Close()
}

// readDump reads dumped data from r. It returns the number of bytes read,
// number of entries read and any error encountered.
func (c *Cache) readDump(r io.Reader) (int, error) {
	en := 0
	gr, err := gzip.NewReader(r)
	if err != nil {
		return en, fmt.Errorf("failed to read gzip header, %w", err)
	}
	defer gr.Close()
	const v2 = "mosdns_cache_v2"
	if gr.Name != dumpHeader && gr.Name != v2 {
		return en, fmt.Errorf("unsupported cache dump header %q", gr.Name)
	}

	var errReadHeaderEOF = errors.New("")
	readBlock := func() error {
		h := pool.GetBuf(8)
		defer pool.ReleaseBuf(h)
		_, err := io.ReadFull(gr, h)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return errReadHeaderEOF
			}
			return fmt.Errorf("failed to read block header, %w", err)
		}
		u := binary.BigEndian.Uint64(h)
		if u > dumpMaximumBlockLength {
			return fmt.Errorf("invalid header, block length is big, %d", u)
		}

		b := pool.GetBuf(int(u))
		defer pool.ReleaseBuf(b)
		_, err = io.ReadFull(gr, b)
		if err != nil {
			return fmt.Errorf("failed to read block data, %w", err)
		}

		block := new(CacheDumpBlock)
		if err := proto.Unmarshal(b, block); err != nil {
			return fmt.Errorf("failed to decode block data, %w", err)
		}

		for _, entry := range block.GetEntries() {
			cacheExpTime := time.Unix(entry.GetCacheExpirationTime(), 0)
			msgExpTime := time.Unix(entry.GetMsgExpirationTime(), 0)
			storedTime := time.Unix(entry.GetMsgStoredTime(), 0)
			resp := new(dns.Msg)
			if err := resp.Unpack(entry.GetMsg()); err != nil {
				return fmt.Errorf("failed to decode dns msg, %w", err)
			}

			raw := entry.GetKey()
			k := key(raw)
			// 5.3.3 and early v1 used a binary key with only the low byte of
			// QTYPE. Recover the full question and RD from the stored response.
			if gr.Name == v2 || (len(raw) >= 4 && raw[1] == 0) {
				if len(raw) < 4 || len(resp.Question) != 1 || raw[0]&^7 != 0 || raw[2] != byte(resp.Question[0].Qtype) || int(raw[3]) != len(raw)-4 {
					continue
				}
				q := &dns.Msg{Question: resp.Question}
				q.RecursionDesired = resp.RecursionDesired
				q.AuthenticatedData = raw[0]&1 != 0
				q.CheckingDisabled = raw[0]&2 != 0
				if raw[0]&4 != 0 {
					q.SetEdns0(1232, true)
				}
				k = key(getMsgKey(q))
			}
			if entry.GetMsgStoredTime() == 0 {
				// Older writers omitted the insertion time.
				storedTime = msgExpTime.Add(-time.Duration(dnsutils.GetMinimalTTL(resp)) * time.Second)
			}
			i := &item{
				resp:           resp,
				storedTime:     storedTime,
				expirationTime: msgExpTime,
			}
			if cacheExpTime.After(time.Now()) {
				c.store(k, i, cacheExpTime)
				en++
			}
		}
		return nil
	}

	for {
		err = readBlock()
		if err != nil {
			if err == errReadHeaderEOF {
				err = nil // This is expected if there is no block to read.
			}
			break
		}
	}

	if err != nil {
		return en, err
	}
	return en, nil
}
