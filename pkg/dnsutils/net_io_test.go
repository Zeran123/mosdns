package dnsutils

import (
	"bytes"
	"github.com/miekg/dns"
	"io"
	"testing"
)

func TestTCPFraming(t *testing.T) {
	for _, n := range []int{0, 5000} {
		q := new(dns.Msg).SetQuestion("example.org.", dns.TypeA)
		if n > 0 {
			q.SetEdns0(4096, false)
			q.IsEdns0().Option = []dns.EDNS0{&dns.EDNS0_PADDING{Padding: make([]byte, n)}}
		}
		var buf bytes.Buffer
		size, err := WriteMsgToTCP(&buf, q)
		if err != nil {
			t.Fatal(err)
		}
		r, read, err := ReadMsgFromTCP(&buf)
		if err != nil || size != read || r.String() != q.String() {
			t.Fatalf("size=%d read=%d err=%v", size, read, err)
		}
	}
}

func BenchmarkTCPWrite(b *testing.B) {
	q := new(dns.Msg).SetQuestion("example.org.", dns.TypeA)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := WriteMsgToTCP(io.Discard, q); err != nil {
			b.Fatal(err)
		}
	}
}
