// Package integration tests zeroport against real servers. It is a separate
// module so that zeroport itself has no dependencies.
package integration

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	echo4 "github.com/labstack/echo/v4"
	"github.com/labstack/echo/v5"
	"github.com/tatsuyayamauchi/zeroport"
	"github.com/valyala/fasthttp"
	"golang.org/x/net/nettest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	hpb "google.golang.org/grpc/health/grpc_health_v1"
)

func get(t *testing.T, c *http.Client, url, want string) {
	t.Helper()
	res, err := c.Get(url)
	if err != nil {
		t.Error(err)
		return
	}
	defer res.Body.Close()
	if b, _ := io.ReadAll(res.Body); string(b) != want {
		t.Errorf("%s: got %q, want %q", url, b, want)
	}
}

// Every server gets the same listener and many concurrent keep-alive requests.
func TestServers(t *testing.T) {
	gin.SetMode(gin.TestMode)
	servers := map[string]func(ctx context.Context, l net.Listener){
		"nethttp": func(_ context.Context, l net.Listener) {
			http.Serve(l, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, "nethttp", r.Context().Err()) }))
		},
		"echo5": func(ctx context.Context, l net.Listener) {
			e := echo.New()
			e.GET("/", func(c *echo.Context) error {
				return c.String(200, fmt.Sprint("echo5", c.Request().Context().Err()))
			})
			echo.StartConfig{Listener: l, HideBanner: true, HidePort: true}.Start(ctx, e)
		},
		"echo4": func(_ context.Context, l net.Listener) {
			e := echo4.New()
			e.HideBanner, e.HidePort, e.Listener = true, true, l
			e.GET("/", func(c echo4.Context) error {
				return c.String(200, fmt.Sprint("echo4", c.Request().Context().Err()))
			})
			e.Start("")
		},
		"gin": func(_ context.Context, l net.Listener) {
			g := gin.New()
			g.GET("/", func(c *gin.Context) { c.String(200, fmt.Sprint("gin", c.Request.Context().Err())) })
			g.RunListener(l)
		},
		"fasthttp": func(_ context.Context, l net.Listener) {
			fasthttp.Serve(l, func(c *fasthttp.RequestCtx) { c.WriteString("fasthttp<nil>") })
		},
	}
	n := zeroport.NewNetwork(4096)
	client := &http.Client{Transport: &http.Transport{DialContext: n.DialContext}, Timeout: 20 * time.Second}
	for name, serve := range servers {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			l, err := n.Listen(name)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan struct{})
			go func() { serve(ctx, l); close(done) }()
			var wg sync.WaitGroup
			for range 8 {
				wg.Go(func() {
					for range 500 {
						get(t, client, "http://"+name+"/", name+"<nil>")
					}
				})
			}
			wg.Wait()
			// Transport may have dialed connections it never used. Shutdown waits
			// more than 5 seconds for those unless the client closes them.
			client.CloseIdleConnections()
			cancel()
			l.Close()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Error("server did not stop")
			}
		})
	}
}

// Code that derives a client IP from the connection gets one.
func TestClientIP(t *testing.T) {
	n := zeroport.NewNetwork(0)
	backend, _ := n.Listen("backend")
	defer backend.Close()
	e := echo.New()
	e.GET("/", func(c *echo.Context) error {
		return c.String(200, c.RealIP()+" "+c.Request().Header.Get("X-Forwarded-For"))
	})
	go http.Serve(backend, e)
	proxy, _ := n.Listen("proxy")
	defer proxy.Close()
	tr := &http.Transport{DialContext: n.DialContext}
	defer tr.CloseIdleConnections()
	rp := httputil.NewSingleHostReverseProxy(&url.URL{Scheme: "http", Host: "backend"})
	rp.Transport = tr
	go http.Serve(proxy, rp)
	get(t, &http.Client{Transport: tr}, "http://backend/", "192.0.2.1 ")
	get(t, &http.Client{Transport: tr}, "http://proxy/", "192.0.2.1 192.0.2.1")
}

// A server that never accepts looks like a slow server, not a slow dial.
func TestResponseHeaderTimeout(t *testing.T) {
	l := zeroport.Listen(0)
	defer l.Close()
	c := &http.Client{Transport: &http.Transport{DialContext: l.DialContext, ResponseHeaderTimeout: 50 * time.Millisecond}}
	_, err := c.Get("http://test/")
	if err == nil || !strings.Contains(err.Error(), "awaiting response headers") {
		t.Errorf("got %v", err)
	}
}

func TestTLS(t *testing.T) {
	l := zeroport.Listen(1024)
	s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, r.Proto) }))
	s.Listener.Close()
	s.Listener = l
	s.EnableHTTP2 = true
	s.StartTLS()
	defer s.Close()
	c := s.Client()
	c.Transport.(*http.Transport).DialContext = l.DialContext
	get(t, c, "https://example.com/", "HTTP/2.0")
}

func TestGRPC(t *testing.T) {
	n := zeroport.NewNetwork(4096)
	l, _ := n.Listen("api")
	s := grpc.NewServer()
	hpb.RegisterHealthServer(s, health.NewServer())
	go s.Serve(l)
	defer s.Stop()
	cc, err := grpc.NewClient("passthrough:///api", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, a string) (net.Conn, error) { return n.DialContext(ctx, "", a) }))
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()
	for range 500 {
		if _, err := hpb.NewHealthClient(cc).Check(t.Context(), &hpb.HealthCheckRequest{}); err != nil {
			t.Fatal(err)
		}
	}
}

// The conformance suite the Go project provides for net.Conn implementations.
// Its round trip writes 13 bytes before reading, so tiny buffers cannot pass.
func TestConformance(t *testing.T) {
	for _, size := range []int{64, 1024, 0} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			nettest.TestConn(t, func() (net.Conn, net.Conn, func(), error) {
				a, b := zeroport.Pipe(size)
				return a, b, func() { a.Close(); b.Close() }, nil
			})
		})
	}
}

// net/http sets and clears a past deadline between keep-alive requests. If the
// cleared deadline leaks, the contexts of later requests are canceled.
func TestNoSpuriousCancel(t *testing.T) {
	l := zeroport.Listen(1024)
	var canceled, dials atomic.Int64
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(20 * time.Microsecond)
		if r.Context().Err() != nil {
			canceled.Add(1)
		}
	})}
	go srv.Serve(l)
	defer srv.Close()
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			tr := &http.Transport{DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				dials.Add(1)
				return l.DialContext(ctx, network, addr)
			}}
			defer tr.CloseIdleConnections()
			for range 5000 {
				get(t, &http.Client{Transport: tr}, "http://test/", "")
			}
		})
	}
	wg.Wait()
	if n := canceled.Load(); n > 0 {
		t.Errorf("%d request contexts were canceled", n)
	}
	// A leaked timeout can also break the connection between requests, which the
	// client hides by dialing again.
	if n := dials.Load(); n != 16 {
		t.Errorf("dialed %d times, want one connection per client (16)", n)
	}
}
