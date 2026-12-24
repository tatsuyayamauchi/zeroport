package zeroport

import (
	"io"
	"net"
	"os"
	"sync"
	"time"
)

// Pipe returns the two ends of a buffered, full-duplex connection. Unlike
// [net.Pipe], writes return as soon as the data fits in the buffer.
// See [Listen] for bufSize.
func Pipe(bufSize int) (net.Conn, net.Conn) {
	return newPipe(bufferSize(bufSize), Addr{"pipe"}, Addr{"pipe"})
}

func newPipe(size int, client, server Addr) (*conn, *conn) {
	a, b := newHalf(size), newHalf(size)
	return &conn{r: a, w: b, local: client, remote: server},
		&conn{r: b, w: a, local: server, remote: client}
}

type conn struct {
	r, w          *half
	local, remote Addr
}

func (c *conn) LocalAddr() net.Addr  { return c.local }
func (c *conn) RemoteAddr() net.Addr { return c.remote }

func (c *conn) Read(b []byte) (int, error) {
	n, err := c.r.read(b)
	if err != nil && err != io.EOF {
		err = c.ioError("read", err)
	}
	return n, err
}

func (c *conn) Write(b []byte) (int, error) {
	n, err := c.w.write(b)
	if err != nil {
		err = c.ioError("write", err)
	}
	return n, err
}

func (c *conn) ioError(op string, err error) error {
	return &net.OpError{Op: op, Net: networkName, Source: c.local, Addr: c.remote, Err: err}
}

func (c *conn) Close() error {
	c.r.closeRead()
	c.w.closeWrite()
	return nil
}

// CloseWrite closes the writing side only. The peer reads the remaining data
// and then io.EOF.
func (c *conn) CloseWrite() error {
	c.w.closeWrite()
	return nil
}

func (c *conn) SetDeadline(t time.Time) error {
	if err := c.SetReadDeadline(t); err != nil {
		return err
	}
	return c.SetWriteDeadline(t)
}

func (c *conn) SetReadDeadline(t time.Time) error {
	c.r.mu.Lock()
	defer c.r.mu.Unlock()
	if c.r.readClosed {
		return opError("set", c.local, net.ErrClosed)
	}
	c.r.readDeadline.set(&c.r.mu, &c.r.canRead, t)
	return nil
}

func (c *conn) SetWriteDeadline(t time.Time) error {
	c.r.mu.Lock()
	closed := c.r.readClosed // set only by Close
	c.r.mu.Unlock()
	if closed {
		return opError("set", c.local, net.ErrClosed)
	}
	c.w.mu.Lock()
	defer c.w.mu.Unlock()
	if c.w.writeClosed {
		return nil // after CloseWrite, as with TCP: no error, and nothing to time out
	}
	c.w.writeDeadline.set(&c.w.mu, &c.w.canWrite, t)
	return nil
}

// half is one direction of a connection: a ring buffer guarded by mu.
//
// The buffer starts empty and grows on demand up to limit, so idle and
// short-lived connections stay cheap. It is not shrunk again.
//
// All waiting uses sync.Cond rather than a second mutex, so blocked goroutines
// honor deadlines and Close, and count as durably blocked for testing/synctest.
type half struct {
	mu                          sync.Mutex
	canRead, canWrite           sync.Cond
	buf                         []byte
	limit                       int // largest len(buf)
	start, n                    int // data is n bytes from start, wrapping around
	readDeadline, writeDeadline deadline
	readClosed, writeClosed     bool
	writing                     bool // a Write is in progress; keeps writes contiguous
}

func newHalf(size int) *half {
	h := &half{limit: size}
	h.canRead.L, h.canWrite.L = &h.mu, &h.mu
	return h
}

func (h *half) read(b []byte) (int, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for {
		switch {
		case h.readClosed:
			return 0, net.ErrClosed
		case h.readDeadline.expired:
			return 0, os.ErrDeadlineExceeded
		case len(b) == 0:
			return 0, nil
		case h.n > 0:
			n := copy(b, h.buf[h.start:min(h.start+h.n, len(h.buf))])
			n += copy(b[n:], h.buf[:h.n-n])
			h.start = (h.start + n) % len(h.buf)
			h.n -= n
			h.canWrite.Broadcast()
			return n, nil
		case h.writeClosed:
			return 0, io.EOF
		}
		h.canRead.Wait()
	}
}

func (h *half) write(b []byte) (int, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for h.writing {
		if err := h.writeErr(); err != nil {
			return 0, err
		}
		h.canWrite.Wait()
	}
	h.writing = true
	defer func() {
		h.writing = false
		h.canWrite.Broadcast()
	}()

	total := 0
	for {
		if err := h.writeErr(); err != nil {
			return total, err
		}
		if len(b) == 0 {
			return total, nil
		}
		if h.n == len(h.buf) {
			if len(h.buf) == h.limit {
				h.canWrite.Wait()
				continue
			}
			h.grow(len(b))
		}
		end := (h.start + h.n) % len(h.buf)
		n := copy(h.buf[end:min(end+len(h.buf)-h.n, len(h.buf))], b)
		h.n += n
		b = b[n:]
		total += n
		h.canRead.Broadcast()
	}
}

// grow enlarges the buffer to hold at least need more bytes if the limit
// allows, and at least doubles it so that repeated growth stays cheap.
func (h *half) grow(need int) {
	size := min(max(2*len(h.buf), minBufferSize, h.n+need), h.limit)
	buf := make([]byte, size)
	n := copy(buf, h.buf[h.start:min(h.start+h.n, len(h.buf))])
	copy(buf[n:], h.buf[:h.n-n])
	h.buf, h.start = buf, 0
}

func (h *half) writeErr() error {
	switch {
	case h.writeClosed:
		return net.ErrClosed
	case h.readClosed:
		return io.ErrClosedPipe
	case h.writeDeadline.expired:
		return os.ErrDeadlineExceeded
	}
	return nil
}

func (h *half) closeRead() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.readClosed = true
	h.buf, h.start, h.n = nil, 0, 0 // nobody can read it anymore
	h.readDeadline.stop()
	h.canRead.Broadcast()
	h.canWrite.Broadcast()
}

func (h *half) closeWrite() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.writeClosed = true
	h.writeDeadline.stop()
	h.canRead.Broadcast()
	h.canWrite.Broadcast()
}

// deadline is guarded by the mutex of the half that owns it.
//
// Timer.Stop does not wait for a callback that has already started, so a stale
// callback may run after the deadline was moved or cleared. Each change bumps
// gen, and a callback from an older generation does nothing. A deadline in the
// past, which net/http uses between keep-alive requests, takes effect without a
// timer. A leaked timeout there would make net/http cancel the context of every
// later request on the connection.
type deadline struct {
	gen     uint64
	timer   *time.Timer
	expired bool
}

func (d *deadline) set(mu *sync.Mutex, wake *sync.Cond, t time.Time) {
	d.stop()
	d.expired = false
	if t.IsZero() {
		return
	}
	dur := time.Until(t)
	if dur <= 0 {
		d.expired = true
		wake.Broadcast()
		return
	}
	gen := d.gen
	d.timer = time.AfterFunc(dur, func() {
		mu.Lock()
		defer mu.Unlock()
		if d.gen == gen {
			d.expired = true
			wake.Broadcast()
		}
	})
}

func (d *deadline) stop() {
	d.gen++
	if d.timer != nil {
		d.timer.Stop()
		d.timer = nil
	}
}
