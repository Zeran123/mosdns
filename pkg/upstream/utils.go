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

package upstream

import (
	"fmt"
	"golang.org/x/net/proxy"
	"net"
	"sync"
)

type socketOpts struct {
	so_mark        int
	bind_to_device string
}

// DialerPool shares SOCKS dialers within a forward plugin, never across routes.
type DialerPool struct{ dialers sync.Map }

type proxyRoute struct {
	address, bootstrap, device string
	mark                       int
}

func (o Opt) tcpDialer(d *net.Dialer) (proxy.ContextDialer, error) {
	if o.Socks5 == "" {
		return d, nil
	}
	route := proxyRoute{o.Socks5, o.Bootstrap, o.BindToDevice, o.SoMark}
	if o.Dialers != nil {
		if cached, ok := o.Dialers.dialers.Load(route); ok {
			return cached.(proxy.ContextDialer), nil
		}
	}
	socks, err := proxy.SOCKS5("tcp", o.Socks5, nil, d)
	if err != nil {
		return nil, fmt.Errorf("init socks5 dialer: %w", err)
	}
	if o.Dialers != nil {
		cached, _ := o.Dialers.dialers.LoadOrStore(route, socks)
		return cached.(proxy.ContextDialer), nil
	}
	return socks.(proxy.ContextDialer), nil
}
