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

package h3roundtripper

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
)

// Transport owns the HTTP/3 client, QUIC transport and its explicitly bound socket.
type Transport struct {
	*http3.Transport
	quic *quic.Transport
}

func New(conn net.PacketConn, addr string, tlsConfig *tls.Config, idle time.Duration) *Transport {
	qt := &quic.Transport{Conn: conn}
	rt := &http3.Transport{
		TLSClientConfig: tlsConfig,
		QUICConfig:      &quic.Config{MaxIdleTimeout: idle, TokenStore: quic.NewLRUTokenStore(4, 8)},
		Dial: func(ctx context.Context, _ string, cfg *tls.Config, qcfg *quic.Config) (*quic.Conn, error) {
			dest, err := net.ResolveUDPAddr("udp", addr)
			if err != nil {
				return nil, err
			}
			return qt.DialEarly(ctx, dest, cfg, qcfg)
		},
	}
	return &Transport{Transport: rt, quic: qt}
}

func (t *Transport) Close() error {
	return errors.Join(t.Transport.Close(), t.quic.Close(), t.quic.Conn.Close())
}
