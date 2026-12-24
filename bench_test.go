package zeroport_test

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"testing"

	"github.com/tatsuyayamauchi/zeroport"
)

// The benchmarks compare zeroport with loopback TCP for a net/http client and
// server. Run them with:
//
//	go test -run '^$' -bench . -benchtime 0.25s -count 6

type network struct {
	name string
	open func() (net.Listener, *http.Transport)
}

var networks = []network{
	{"tcp", func() (net.Listener, *http.Transport) {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			panic(err)
		}
		return l, &http.Transport{MaxIdleConnsPerHost: 100}
	}},
	{"zeroport", func() (net.Listener, *http.Transport) {
		l := zeroport.Listen(0)
		return l, &http.Transport{MaxIdleConnsPerHost: 100,
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) { return l.DialContext(ctx) }}
	}},
}

var payload = bytes.Repeat([]byte("x"), 1<<20)

func each(b *testing.B, f func(b *testing.B, c *http.Client, url string)) {
	for _, n := range networks {
		b.Run(n.name, func(b *testing.B) {
			l, tr := n.open()
			mux := http.NewServeMux()
			mux.HandleFunc("/small", func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "ok") })
			mux.HandleFunc("/large", func(w http.ResponseWriter, r *http.Request) { w.Write(payload) })
			mux.HandleFunc("/upload", func(w http.ResponseWriter, r *http.Request) { io.Copy(io.Discard, r.Body) })
			srv := &http.Server{Handler: mux}
			go srv.Serve(l)
			defer srv.Close()
			defer tr.CloseIdleConnections()
			f(b, &http.Client{Transport: tr}, "http://"+l.Addr().String())
		})
	}
}

func do(b *testing.B, c *http.Client, method, url string, body []byte, want int64) {
	req, _ := http.NewRequest(method, url, bytes.NewReader(body))
	res, err := c.Do(req)
	if err != nil {
		b.Fatal(err)
	}
	n, err := io.Copy(io.Discard, res.Body)
	res.Body.Close()
	if err != nil || res.StatusCode != http.StatusOK || n != want {
		b.Fatalf("%s %s: status %d, %d bytes, %v", method, url, res.StatusCode, n, err)
	}
}

// One request on a connection that is reused.
func BenchmarkKeepAlive(b *testing.B) {
	each(b, func(b *testing.B, c *http.Client, u string) {
		for b.Loop() {
			do(b, c, "GET", u+"/small", nil, 2)
		}
	})
}

// One request on a new connection each time.
func BenchmarkNewConn(b *testing.B) {
	each(b, func(b *testing.B, c *http.Client, u string) {
		c.Transport.(*http.Transport).DisableKeepAlives = true
		for b.Loop() {
			do(b, c, "GET", u+"/small", nil, 2)
		}
	})
}

func BenchmarkDownload1MiB(b *testing.B) {
	each(b, func(b *testing.B, c *http.Client, u string) {
		for b.Loop() {
			do(b, c, "GET", u+"/large", nil, 1<<20)
		}
	})
}

func BenchmarkUpload1MiB(b *testing.B) {
	each(b, func(b *testing.B, c *http.Client, u string) {
		for b.Loop() {
			do(b, c, "POST", u+"/upload", payload, 0)
		}
	})
}
