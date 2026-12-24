package zeroport

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// A name can be reused only after its listener is closed.
func TestDuplicateName(t *testing.T) {
	n := NewNetwork(64)
	l, err := n.Listen("a")
	if err != nil {
		t.Fatal(err)
	}
	if l2, err := n.Listen("a"); l2 != nil || !errors.Is(err, ErrAddrInUse) {
		t.Fatalf("got %v, %v", l2, err)
	}
	l.Close()
	l.Close()
	if _, err := n.Listen("a"); err != nil {
		t.Fatal(err)
	}
	if _, err := n.DialContext(t.Context(), "tcp", "none:80"); !errors.Is(err, ErrConnRefused) {
		t.Fatal(err)
	}
}

// Dial succeeds before Accept, connections are accepted in order, and data
// written early is not lost.
func TestDialBeforeAccept(t *testing.T) {
	l := Listen(0)
	defer l.Close()
	for i := range 3 {
		c, err := l.Dial()
		if err != nil {
			t.Fatal(err)
		}
		c.Write([]byte{byte(i)})
		c.Close()
	}
	for i := range 3 {
		s, err := l.Accept()
		if err != nil {
			t.Fatal(err)
		}
		if got, err := io.ReadAll(s); len(got) != 1 || got[0] != byte(i) || err != nil {
			t.Errorf("connection %d: read %v, %v", i, got, err)
		}
	}
}

// Closing a listener closes connections nobody accepted, unblocks every Accept,
// and leaves accepted connections open.
func TestListenerClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := Listen(0)
		accepted, _ := l.Dial()
		s, _ := l.Accept()
		pending, _ := l.Dial()
		read := make(chan error, 1)
		go func() { _, err := pending.Read(make([]byte, 1)); read <- err }()
		synctest.Wait()
		l.Close()
		if err := <-read; err != io.EOF {
			t.Errorf("Read on a pending connection = %v", err)
		}
		if _, err := pending.Write([]byte("x")); !errors.Is(err, io.ErrClosedPipe) {
			t.Errorf("Write on a pending connection = %v", err)
		}
		accepted.Write([]byte("x"))
		if _, err := s.Read(make([]byte, 1)); err != nil {
			t.Errorf("accepted connection: %v", err)
		}

		l = Listen(0)
		errs := make(chan error, 3)
		for range 3 {
			go func() { _, err := l.Accept(); errs <- err }()
		}
		synctest.Wait()
		l.Close()
		for range 3 {
			if err := <-errs; !errors.Is(err, net.ErrClosed) {
				t.Errorf("Accept = %v", err)
			}
		}
	})
}

// However Dial and Close race, no connection is left dangling: it is refused,
// accepted, or closed.
func TestDialCloseRace(t *testing.T) {
	for range 5000 {
		l := Listen(0)
		go func() {
			if s, err := l.Accept(); err == nil {
				s.Close()
			}
		}()
		go l.Close()
		c, err := l.Dial()
		if err != nil {
			if !errors.Is(err, ErrConnRefused) {
				t.Fatal(err)
			}
			continue
		}
		c.SetReadDeadline(time.Now().Add(10 * time.Second))
		if _, err := c.Read(make([]byte, 1)); err != io.EOF {
			t.Fatal(err)
		}
	}
}

// Client addresses are unique.
func TestUniqueClientAddr(t *testing.T) {
	l := Listen(64)
	seen := map[string]bool{}
	for range 1000 {
		go l.Dial()
		s, err := l.Accept()
		if err != nil {
			t.Fatal(err)
		}
		a := s.RemoteAddr().String()
		if seen[a] {
			t.Fatal("duplicate", a)
		}
		seen[a] = true
	}
}

// Data arrives in order, and callers may reuse their slice after Write returns.
func TestOrderAndCopy(t *testing.T) {
	c, s := Pipe(7)
	go func() {
		b := make([]byte, 3)
		for i := range 10000 {
			b[0], b[1], b[2] = byte(i), byte(i>>8), 0xAA
			c.Write(b)
			b[0], b[1], b[2] = 0, 0, 0
		}
		c.Close()
	}()
	got, err := io.ReadAll(s)
	if err != nil || len(got) != 30000 {
		t.Fatal(len(got), err)
	}
	for i := range 10000 {
		if got[3*i] != byte(i) || got[3*i+1] != byte(i>>8) || got[3*i+2] != 0xAA {
			t.Fatal("corrupted at", i)
		}
	}
}

// Concurrent writes do not interleave, and a queued Write honors its deadline.
func TestConcurrentWrite(t *testing.T) {
	c, s := Pipe(3)
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			for range 500 {
				c.Write([]byte{byte(g), byte(g), byte(g), byte(g), byte(g)})
			}
		})
	}
	go func() { wg.Wait(); c.Close() }()
	b := make([]byte, 5)
	for range 4000 {
		if _, err := io.ReadFull(s, b); err != nil {
			t.Fatal(err)
		}
		for _, x := range b {
			if x != b[0] {
				t.Fatal("interleaved", b)
			}
		}
	}
	synctest.Test(t, func(t *testing.T) {
		c, _ := Pipe(1)
		c.SetWriteDeadline(time.Now().Add(time.Hour))
		errs := make(chan error, 2)
		for range 2 {
			go func() { _, err := c.Write([]byte("xx")); errs <- err }()
		}
		synctest.Wait()
		for range 2 {
			if err := <-errs; !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Error(err)
			}
		}
	})
}

// A cleared deadline must never fire, even if its timer had already started.
func TestClearedDeadlineDoesNotFire(t *testing.T) {
	c, s := Pipe(16)
	b := make([]byte, 1)
	for i := range 50000 {
		s.SetReadDeadline(time.Now().Add(time.Microsecond))
		s.SetReadDeadline(time.Time{})
		go c.Write([]byte{1})
		if _, err := s.Read(b); err != nil {
			t.Fatalf("iteration %d: %v", i, err)
		}
	}
}

func TestPartialWriteAndErrors(t *testing.T) {
	c, s := Pipe(4)
	c.SetWriteDeadline(time.Now().Add(10 * time.Millisecond))
	if n, err := c.Write([]byte("0123456789")); n != 4 || !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Errorf("Write = %d, %v; want 4, deadline exceeded", n, err)
	}
	c.Close()
	if got, err := io.ReadAll(s); string(got) != "0123" || err != nil {
		t.Errorf("ReadAll = %q, %v", got, err)
	}
	if _, err := c.Read(nil); !errors.Is(err, net.ErrClosed) {
		t.Errorf("Read after Close = %v", err)
	}
	l := Listen(0)
	l.Close()
	if _, err := l.Accept(); !errors.Is(err, net.ErrClosed) {
		t.Errorf("Accept after Close = %v", err)
	}
	if _, err := l.Dial(); !errors.Is(err, ErrConnRefused) {
		t.Errorf("Dial after Close = %v", err)
	}
}

// Buffers are allocated on demand, grow up to the limit, and keep their
// contents when they grow while wrapped around.
func TestBufferGrowth(t *testing.T) {
	c, s := Pipe(4096)
	h := c.w
	if len(h.buf) != 0 {
		t.Fatalf("new connection allocated %d bytes", len(h.buf))
	}
	write := func(b []byte) {
		t.Helper()
		if n, err := c.Write(b); n != len(b) || err != nil {
			t.Fatalf("Write = %d, %v", n, err)
		}
	}
	read := func(n int) []byte {
		t.Helper()
		b := make([]byte, n)
		if _, err := io.ReadFull(s, b); err != nil {
			t.Fatal(err)
		}
		return b
	}
	seq := func(from, n int) []byte {
		b := make([]byte, n)
		for i := range b {
			b[i] = byte(from + i)
		}
		return b
	}

	write(seq(0, 500))
	if len(h.buf) != minBufferSize {
		t.Fatalf("len(buf) = %d, want %d", len(h.buf), minBufferSize)
	}
	read(400)            // data is now [400, 500)
	write(seq(500, 300)) // wraps around the 512-byte buffer
	if len(h.buf) != minBufferSize || h.start+h.n <= len(h.buf) {
		t.Fatalf("expected wrapped data: len=%d start=%d n=%d", len(h.buf), h.start, h.n)
	}
	write(seq(800, 2000)) // grows while wrapped
	if got, want := read(2400), seq(400, 2400); string(got) != string(want) {
		t.Fatal("data corrupted by growth")
	}

	// A write larger than the limit fills the buffer to the limit and blocks.
	c.SetWriteDeadline(time.Now().Add(10 * time.Millisecond))
	if n, err := c.Write(make([]byte, 10000)); n != 4096 || !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("Write = %d, %v; want 4096, deadline exceeded", n, err)
	}
	if len(h.buf) != 4096 {
		t.Fatalf("len(buf) = %d, want the limit 4096", len(h.buf))
	}
}

// The name is free as soon as Accept reports that the listener is closed.
func TestNameReleasedBeforeAcceptFails(t *testing.T) {
	for range 50000 {
		n := NewNetwork(0)
		l, _ := n.Listen("a")
		go l.Close()
		l.Accept()
		if _, err := n.Listen("a"); err != nil {
			t.Fatal(err)
		}
	}
}

func TestCloseWrite(t *testing.T) {
	c, s := Pipe(0)
	c.Write([]byte("req"))
	if err := c.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if got, err := io.ReadAll(s); string(got) != "req" || err != nil {
		t.Errorf("peer read %q, %v", got, err)
	}
	if _, err := c.Write([]byte("x")); !errors.Is(err, net.ErrClosed) {
		t.Errorf("Write after CloseWrite = %v", err)
	}
	// The other direction still works, including deadlines.
	if err := c.SetDeadline(time.Now().Add(time.Minute)); err != nil {
		t.Errorf("SetDeadline after CloseWrite = %v", err)
	}
	s.Write([]byte("res"))
	s.Close()
	if got, err := io.ReadAll(c); string(got) != "res" || err != nil {
		t.Errorf("read %q, %v", got, err)
	}
	c.Close()
	for name, set := range map[string]func(time.Time) error{
		"SetDeadline": c.SetDeadline, "SetReadDeadline": c.SetReadDeadline, "SetWriteDeadline": c.SetWriteDeadline,
	} {
		if err := set(time.Time{}); !errors.Is(err, net.ErrClosed) {
			t.Errorf("%s after Close = %v", name, err)
		}
	}
}

// A Write waiting for space fails when the peer closes.
func TestPeerCloseUnblocksWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, s := Pipe(1)
		errs := make(chan error, 1)
		go func() { _, err := c.Write([]byte("xx")); errs <- err }()
		synctest.Wait()
		s.Close()
		if err := <-errs; !errors.Is(err, io.ErrClosedPipe) {
			t.Errorf("pending Write = %v", err)
		}
		if _, err := c.Write([]byte("x")); !errors.Is(err, io.ErrClosedPipe) {
			t.Errorf("Write to closed peer = %v", err)
		}
	})
}

// Every waiter that can make progress is woken, without help from later calls.
func TestWakesAllWaiters(t *testing.T) {
	for range 50 {
		synctest.Test(t, func(t *testing.T) {
			c, s := Pipe(4)
			done := make(chan struct{}, 2)
			go func() { c.Write(make([]byte, 5)); done <- struct{}{} }()
			synctest.Wait()
			go func() { c.Write(make([]byte, 1)); done <- struct{}{} }()
			synctest.Wait()
			io.ReadFull(s, make([]byte, 4))
			<-done
			<-done

			c, s = Pipe(4)
			for range 2 {
				go func() { s.Read(make([]byte, 1)); done <- struct{}{} }()
			}
			synctest.Wait()
			c.Write(make([]byte, 2))
			<-done
			<-done
		})
	}
}

func TestDialCanceledContext(t *testing.T) {
	n := NewNetwork(0)
	n.Listen("a")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := n.DialContext(ctx, "", "a"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestReadEdgeCases(t *testing.T) {
	c, s := Pipe(0)
	if n, err := s.Read(nil); n != 0 || err != nil {
		t.Errorf("empty Read = %d, %v", n, err)
	}
	c.Write([]byte("x"))
	s.SetReadDeadline(time.Unix(1, 0))
	_, err := s.Read(make([]byte, 1))
	var ne net.Error
	if _, ok := err.(*net.OpError); !ok || !errors.Is(err, os.ErrDeadlineExceeded) || !errors.As(err, &ne) || !ne.Timeout() {
		t.Errorf("Read past the deadline with data buffered = %#v", err)
	}
}

func TestBufferSizeAndLookup(t *testing.T) {
	n := NewNetwork(4)
	plain, _ := n.Listen("a")
	withPort, _ := n.Listen("a:80")
	for _, tc := range []struct {
		addr string
		want *Listener
	}{{"a", plain}, {"a:80", withPort}, {"a:81", plain}} {
		go n.DialContext(t.Context(), "", tc.addr)
		s, err := tc.want.Accept()
		if err != nil || s.LocalAddr() != tc.want.Addr() {
			t.Fatalf("%s reached %v, %v", tc.addr, s, err)
		}
		s.SetWriteDeadline(time.Now().Add(time.Millisecond))
		if n, _ := s.Write(make([]byte, 100)); n != 4 {
			t.Errorf("buffered %d bytes, want 4", n)
		}
	}
	defer func() {
		if recover() == nil {
			t.Error("Listen(-1) did not panic")
		}
	}()
	Listen(-1)
}

func TestAddresses(t *testing.T) {
	n := NewNetwork(0)
	l, _ := n.Listen("api")
	l2, _ := n.Listen("web")
	seen := map[string]bool{}
	for _, l := range []*Listener{l, l2} {
		accepted := make(chan net.Conn, 1)
		go func() { s, _ := l.Accept(); accepted <- s }()
		c, err := l.Dial()
		if err != nil {
			t.Fatal(err)
		}
		s := <-accepted
		if c.RemoteAddr() != l.Addr() || s.LocalAddr() != l.Addr() || c.LocalAddr() != s.RemoteAddr() {
			t.Errorf("client %v -> %v, server %v -> %v", c.LocalAddr(), c.RemoteAddr(), s.LocalAddr(), s.RemoteAddr())
		}
		host, _, err := net.SplitHostPort(s.RemoteAddr().String())
		if err != nil || net.ParseIP(host) == nil {
			t.Errorf("client address %v has no IP: %v", s.RemoteAddr(), err)
		}
		if seen[s.RemoteAddr().String()] {
			t.Errorf("client address %v reused within a network", s.RemoteAddr())
		}
		seen[s.RemoteAddr().String()] = true
	}
	if got := l.Addr().Network() + " " + l.Addr().String(); got != "zeroport api" {
		t.Errorf("listener address = %q", got)
	}
}

func TestClientAddressRange(t *testing.T) {
	var a clientAddrs
	for _, tc := range []struct {
		n    uint64
		want string
	}{{0, "192.0.2.1:10001"}, {55534, "192.0.2.1:65535"}, {55535, "192.0.2.2:10001"}, {55535*254 - 1, "192.0.2.254:65535"}, {55535 * 254, "192.0.2.1:10001"}} {
		a.n.Store(tc.n)
		if got := a.next().String(); got != tc.want {
			t.Errorf("address %d = %s, want %s", tc.n, got, tc.want)
		}
	}
}
