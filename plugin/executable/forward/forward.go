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

package fastforward

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"github.com/IrineSistiana/mosdns/v5/coremain"
	"github.com/IrineSistiana/mosdns/v5/pkg/query_context"
	"github.com/IrineSistiana/mosdns/v5/pkg/upstream"
	"github.com/IrineSistiana/mosdns/v5/pkg/utils"
	"github.com/IrineSistiana/mosdns/v5/plugin/executable/sequence"
	"github.com/miekg/dns"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"
	"strings"
	"sync"
	"time"
)

const PluginType = "forward"

func init() {
	coremain.RegNewPluginFunc(PluginType, Init, func() any { return new(Args) })
	sequence.MustRegExecQuickSetup(PluginType, quickSetup)
}

const (
	maxConcurrentQueries = 3
	queryTimeout         = time.Second * 5
)

type Args struct {
	Upstreams  []UpstreamConfig `yaml:"upstreams"`
	Concurrent int              `yaml:"concurrent"`

	// Global options.
	Socks5       string `yaml:"socks5"`
	SoMark       int    `yaml:"so_mark"`
	BindToDevice string `yaml:"bind_to_device"`
	Bootstrap    string `yaml:"bootstrap"`
}

type UpstreamConfig struct {
	FailureThreshold     int    `yaml:"failure_threshold"`
	HealthCheckInterval  int    `yaml:"health_check_interval"`
	Preconnect           bool   `yaml:"preconnect"`
	HTTP2ReadIdleTimeout int    `yaml:"http2_read_idle_timeout"`
	HTTP2PingTimeout     int    `yaml:"http2_ping_timeout"`
	Tag                  string `yaml:"tag"`
	Addr                 string `yaml:"addr"` // Required.
	DialAddr             string `yaml:"dial_addr"`
	IdleTimeout          int    `yaml:"idle_timeout"`
	MaxConns             int    `yaml:"max_conns"`
	EnablePipeline       bool   `yaml:"enable_pipeline"`
	EnableHTTP3          bool   `yaml:"enable_http3"`
	InsecureSkipVerify   bool   `yaml:"insecure_skip_verify"`

	Socks5       string `yaml:"socks5"`
	SoMark       int    `yaml:"so_mark"`
	BindToDevice string `yaml:"bind_to_device"`
	Bootstrap    string `yaml:"bootstrap"`
}

func Init(bp *coremain.BP, args any) (any, error) {
	f, err := NewForward(args.(*Args), Opts{Logger: bp.L(), MetricsTag: bp.Tag()})
	if err != nil {
		return nil, err
	}
	if err := f.RegisterMetricsTo(prometheus.WrapRegistererWithPrefix(PluginType+"_", bp.M().GetMetricsReg())); err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

var _ sequence.Executable = (*Forward)(nil)
var _ sequence.QuickConfigurableExec = (*Forward)(nil)

type Forward struct {
	stop     context.CancelFunc
	monitors sync.WaitGroup
	args     *Args

	logger       *zap.Logger
	us           map[*upstreamWrapper]struct{}
	tag2Upstream map[string]*upstreamWrapper // for fast tag lookup only.
}

type Opts struct {
	Logger     *zap.Logger
	MetricsTag string
}

// NewForward inits a Forward from given args.
// args must contain at least one upstream.
func NewForward(args *Args, opt Opts) (*Forward, error) {
	if len(args.Upstreams) == 0 {
		return nil, errors.New("no upstream is configured")
	}
	if opt.Logger == nil {
		opt.Logger = zap.NewNop()
	}

	ctx, stop := context.WithCancel(context.Background())
	f := &Forward{
		stop:         stop,
		args:         args,
		logger:       opt.Logger,
		us:           make(map[*upstreamWrapper]struct{}),
		tag2Upstream: make(map[string]*upstreamWrapper),
	}

	applyGlobal := func(c *UpstreamConfig) {
		utils.SetDefaultString(&c.Socks5, args.Socks5)
		utils.SetDefaultUnsignNum(&c.SoMark, args.SoMark)
		utils.SetDefaultString(&c.BindToDevice, args.BindToDevice)
		utils.SetDefaultString(&c.Bootstrap, args.Bootstrap)
	}

	dialers := new(upstream.DialerPool)
	for i, c := range args.Upstreams {
		if len(c.Addr) == 0 {
			_ = f.Close()
			return nil, fmt.Errorf("#%d upstream invalid args, addr is required", i)
		}
		applyGlobal(&c)
		if c.FailureThreshold <= 0 {
			c.FailureThreshold = 3
		}
		if c.HealthCheckInterval <= 0 {
			c.HealthCheckInterval = 10
		}

		uw := newWrapper(c, opt.MetricsTag)
		uOpt := upstream.Opt{
			Dialers:              dialers,
			HTTP2ReadIdleTimeout: time.Duration(c.HTTP2ReadIdleTimeout) * time.Second,
			HTTP2PingTimeout:     time.Duration(c.HTTP2PingTimeout) * time.Second,
			DialAddr:             c.DialAddr,
			Socks5:               c.Socks5,
			SoMark:               c.SoMark,
			BindToDevice:         c.BindToDevice,
			IdleTimeout:          time.Duration(c.IdleTimeout) * time.Second,
			MaxConns:             c.MaxConns,
			EnablePipeline:       c.EnablePipeline,
			EnableHTTP3:          c.EnableHTTP3,
			Bootstrap:            c.Bootstrap,
			TLSConfig: &tls.Config{
				InsecureSkipVerify: c.InsecureSkipVerify,
				ClientSessionCache: tls.NewLRUClientSessionCache(4),
			},
			Logger:        opt.Logger,
			EventObserver: uw,
		}

		u, err := upstream.NewUpstream(c.Addr, uOpt)
		if err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("failed to init upstream #%d: %w", i, err)
		}
		uw.u = u
		f.us[uw] = struct{}{}

		if len(c.Tag) > 0 {
			if _, dup := f.tag2Upstream[c.Tag]; dup {
				_ = f.Close()
				return nil, fmt.Errorf("duplicated upstream tag %s", c.Tag)
			}
			f.tag2Upstream[c.Tag] = uw
		}
	}

	for u := range f.us {
		f.monitors.Go(func() { u.monitor(ctx) })
	}
	return f, nil
}

func (f *Forward) RegisterMetricsTo(r prometheus.Registerer) error {
	for wu := range f.us {
		// Only register metrics for upstream that has a tag.
		if len(wu.cfg.Tag) == 0 {
			continue
		}
		if err := wu.registerMetricsTo(r); err != nil {
			return err
		}
	}
	return nil
}

func (f *Forward) Exec(ctx context.Context, qCtx *query_context.Context) (err error) {
	r, err := f.exchange(ctx, qCtx, f.us)
	if err != nil {
		return err
	}
	qCtx.SetResponse(r)
	return nil
}

// QuickConfigureExec format: [upstream_tag]...
func (f *Forward) QuickConfigureExec(args string) (any, error) {
	var us map[*upstreamWrapper]struct{}
	if len(args) == 0 { // No args, use all upstreams.
		us = f.us
	} else { // Pick up upstreams by tags.
		us = make(map[*upstreamWrapper]struct{})
		for _, tag := range strings.Fields(args) {
			u := f.tag2Upstream[tag]
			if u == nil {
				return nil, fmt.Errorf("cannot find upstream by tag %s", tag)
			}
			us[u] = struct{}{}
		}
	}
	var execFunc sequence.ExecutableFunc = func(ctx context.Context, qCtx *query_context.Context) error {
		r, err := f.exchange(ctx, qCtx, us)
		if err != nil {
			return err
		}
		qCtx.SetResponse(r)
		return nil
	}
	return execFunc, nil
}

func (f *Forward) Close() error {
	f.stop()
	f.monitors.Wait()
	for u := range f.us {
		_ = (*u).Close()
	}
	return nil
}

func (f *Forward) exchange(ctx context.Context, qCtx *query_context.Context, us map[*upstreamWrapper]struct{}) (*dns.Msg, error) {
	if len(us) == 0 {
		return nil, errors.New("no upstream to exchange")
	}

	mcq := f.args.Concurrent
	if mcq <= 0 {
		mcq = 1
	}
	if mcq > maxConcurrentQueries {
		mcq = maxConcurrentQueries
	}

	type res struct {
		r   *dns.Msg
		u   *upstreamWrapper
		err error
	}

	ctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()
	resChan := make(chan res, mcq)
	uqid := qCtx.Id()
	sent := 0
	var selected [maxConcurrentQueries]UpstreamConfig
upstreams:
	for u := range us {
		if sent >= mcq {
			break
		}
		cfg := u.cfg
		// Scheduling options and aliases do not change the destination.
		cfg.Tag = ""
		cfg.Preconnect = false
		cfg.FailureThreshold, cfg.HealthCheckInterval = 0, 0
		for _, prev := range selected[:sent] {
			if prev == cfg {
				continue upstreams
			}
		}
		if !u.reserve() {
			continue
		}
		selected[sent] = cfg
		sent++

		u := u
		// Packing a message can modify its OPT record.
		qc := qCtx.Q().Copy()
		go func() {
			r, err := u.ExchangeContext(ctx, qc)
			if err != nil && ctx.Err() != context.Canceled {
				f.logger.Warn(
					"upstream error",
					zap.Uint32("uqid", uqid),
					zap.Inline((*queryInfo)(qc)),
					zap.String("upstream", u.name()),
					zap.Error(err),
				)
			}
			resChan <- res{r: r, err: err, u: u}
		}()
	}

	if sent == 0 {
		return nil, upstream.ErrUnavailable
	}
	var fallback *dns.Msg
	es := new(utils.Errors)
	for i := 0; i < sent; i++ {
		select {
		case res := <-resChan:
			r, u, err := res.r, res.u, res.err
			if err != nil {
				es.Append(&upstreamErr{
					upstreamName: u.name(),
					err:          err,
				})
				continue
			}
			if r.Rcode == dns.RcodeSuccess || r.Rcode == dns.RcodeNameError {
				return r, nil
			}
			// Keep a DNS error only as a fallback while other upstreams are pending.
			if fallback == nil {
				fallback = r
			}
		case <-ctx.Done():
			if ctx.Err() == context.DeadlineExceeded && fallback != nil {
				return fallback, nil
			}
			es.Append(fmt.Errorf("exchange: %w", ctx.Err()))
			return nil, es
		}
	}
	if fallback != nil {
		return fallback, nil
	}
	return nil, es
}

func quickSetup(bq sequence.BQ, s string) (any, error) {
	args := new(Args)
	args.Concurrent = maxConcurrentQueries
	for _, u := range strings.Fields(s) {
		args.Upstreams = append(args.Upstreams, UpstreamConfig{Addr: u})
	}
	return NewForward(args, Opts{Logger: bq.L()})
}
