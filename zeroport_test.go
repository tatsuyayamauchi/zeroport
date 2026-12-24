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

// Closing a listener unblocks dials that nobody accepted.
func TestCloseUnblocksDial(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := NewNetwork(64)
		l, _ := n.Listen("a")
		errs := make(chan error, 5)
		for range 5 {
			go func() { _, err := n.DialContext(context.Background(), "mem", "a"); errs <- err }()
		}
		synctest.Wait()
		l.Close()
		for range 5 {
			if err := <-errs; !errors.Is(err, ErrConnRefused) {
				t.Error(err)
			}
		}
	})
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
	h := c.(*conn).w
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
