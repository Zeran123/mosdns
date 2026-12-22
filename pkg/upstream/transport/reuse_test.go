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

package transport

import (
	"context"
	"github.com/miekg/dns"
	"io"
	"sync"
	"testing"
	"time"
)

// Leak and race tests.
func Test_ReuseConnTransport(t *testing.T) {
	// no error
	testReuseConnTransport(t, IOOpts{
		DialFunc:  dial,
		WriteFunc: write,
		ReadFunc:  read,
	})

	// dnsConn error
	testReuseConnTransport(t, IOOpts{
		DialFunc:  dialErr,
		WriteFunc: write,
		ReadFunc:  read,
	})
	testReuseConnTransport(t, IOOpts{
		DialFunc:  dial,
		WriteFunc: writeErr,
		ReadFunc:  read,
	})
	testReuseConnTransport(t, IOOpts{
		DialFunc:  dial,
		WriteFunc: write,
		ReadFunc:  readErr,
	})

	// random err
	testReuseConnTransport(t, IOOpts{
		DialFunc:  dialErrP,
		WriteFunc: writeErrP,
		ReadFunc:  readErrP,
	})
}

func testReuseConnTransport(t *testing.T, ioOpts IOOpts) {
	t.Helper()
	po := ReuseConnOpts{
		IOOpts: ioOpts,
	}
	rt := NewReuseConnTransport(po)
	defer rt.Close()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	q := new(dns.Msg)
	q.SetQuestion("test.", dns.TypeA)
	connsNum := 4
	for l := 0; l < 4; l++ {
		wg := new(sync.WaitGroup)
		for i := 0; i < connsNum; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, _ = rt.ExchangeContext(ctx, q)
			}()
		}
		wg.Wait()
	}

	rt.m.Lock()
	pl := len(rt.conns)
	il := len(rt.idledConns)
	rt.m.Unlock()
	if pl > connsNum {
		t.Fatalf("max %d active conn, but got %d active conn(s)", connsNum, pl)
	}
	if il > connsNum {
		t.Fatalf("max %d active conn, but got %d idled conn(s)", connsNum, pl)
	}
}

func TestRetryOnlyOnReusedConnection(t *testing.T) {
	for _, warm := range []bool{false, true} {
		writes := 0
		rt := NewReuseConnTransport(ReuseConnOpts{IOOpts: IOOpts{
			DialFunc: dial, ReadFunc: read, WriteFunc: func(w io.Writer, q *dns.Msg) (int, error) {
				writes++
				if !warm || writes == 2 {
					return writeErr(w, q)
				}
				return write(w, q)
			},
		}})
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		q := new(dns.Msg).SetQuestion("example.org.", dns.TypeA)
		if warm {
			if _, err := rt.ExchangeContext(ctx, q); err != nil {
				t.Fatal(err)
			}
		}
		_, err := rt.ExchangeContext(ctx, q)
		cancel()
		rt.Close()
		if warm && (err != nil || writes != 3) || !warm && (err == nil || writes != 1) {
			t.Errorf("warm=%v writes=%d err=%v", warm, writes, err)
		}
	}
}
