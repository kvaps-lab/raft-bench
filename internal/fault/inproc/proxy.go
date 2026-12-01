package inproc

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"net"
	"net/textproto"
	"sync"
	"time"
)

const (
	// maxHeadBytes caps the request head the proxy is willing to buffer
	// while looking for X-Server-From; raft heads are a few hundred bytes.
	maxHeadBytes = 32 << 10
	// dialTimeout bounds connecting to the member's real peer listener.
	dialTimeout = 5 * time.Second
)

// proxy is the ingress in front of one member's peer listener. It reads
// the head of the first request on each connection to learn the sender
// from its X-Server-From header, refuses connections whose sender is cut
// off from this member, and forwards everything else to the member's real
// listener, splicing the connection byte-for-byte after the head.
type proxy struct {
	name   string
	ln     net.Listener
	target string

	// sniffTimeout bounds reading the first request head; tests shrink it.
	sniffTimeout time.Duration

	wg sync.WaitGroup

	mu    sync.Mutex
	cut   map[string]int      // source ID -> number of faults cutting it
	conns map[net.Conn]string // open connections -> source ID ("" while unknown)
}

func newProxy(name, target string) (*proxy, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("listen: %w", err)
	}
	p := &proxy{
		name:         name,
		ln:           ln,
		target:       target,
		sniffTimeout: 30 * time.Second,
		cut:          map[string]int{},
		conns:        map[net.Conn]string{},
	}
	p.wg.Add(1)
	go p.serve()
	return p, nil
}

func (p *proxy) addr() string { return p.ln.Addr().String() }

// sniffDeadline is how long handle waits for the first request head.
func (p *proxy) sniffDeadline() time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.sniffTimeout
}

// setSniffTimeout changes the sniff deadline; used by tests.
func (p *proxy) setSniffTimeout(d time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.sniffTimeout = d
}

func (p *proxy) serve() {
	defer p.wg.Done()
	for {
		conn, err := p.ln.Accept()
		if err != nil {
			return // listener closed
		}
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			p.handle(conn)
		}()
	}
}

func (p *proxy) handle(src net.Conn) {
	p.track("", src)
	defer p.untrack(src)
	defer func() { _ = src.Close() }()

	if err := src.SetReadDeadline(time.Now().Add(p.sniffDeadline())); err != nil {
		return
	}
	br := bufio.NewReader(src)
	head, from, err := readHead(br)
	if err != nil {
		return
	}
	if err := src.SetReadDeadline(time.Time{}); err != nil {
		return
	}

	// The cut check and the re-keying happen under one lock so a cut
	// racing the sniff can neither slip a connection through nor miss an
	// established one.
	p.mu.Lock()
	if from != "" && p.cut[from] > 0 {
		p.mu.Unlock()
		return
	}
	p.conns[src] = from
	p.mu.Unlock()

	dst, err := net.DialTimeout("tcp", p.target, dialTimeout)
	if err != nil {
		return
	}
	if err := dst.SetWriteDeadline(time.Now().Add(dialTimeout)); err != nil {
		_ = dst.Close()
		return
	}
	if _, err := dst.Write(head); err != nil {
		_ = dst.Close()
		return
	}
	if err := dst.SetWriteDeadline(time.Time{}); err != nil {
		_ = dst.Close()
		return
	}
	splice(dst, src, br)
}

// cut marks the link from src as cut and closes its open connections.
func (p *proxy) cutLink(src string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cut[src]++
	for conn, from := range p.conns {
		if from == src {
			_ = conn.Close()
		}
	}
}

// uncutLink ends one cut of the link from src.
func (p *proxy) uncutLink(src string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cut[src] > 0 {
		p.cut[src]--
	}
}

func (p *proxy) track(key string, conn net.Conn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.conns[conn] = key
}

func (p *proxy) untrack(conn net.Conn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.conns, conn)
}

func (p *proxy) close() {
	_ = p.ln.Close()
	p.mu.Lock()
	for conn := range p.conns {
		_ = conn.Close()
	}
	p.mu.Unlock()
	p.wg.Wait()
}

// readHead reads one HTTP request head from br and returns it verbatim
// along with the X-Server-From header value ("" when absent). It stops at
// the blank line; whatever follows the head stays buffered in br.
func readHead(br *bufio.Reader) (head []byte, from string, err error) {
	for {
		line, err := br.ReadBytes('\n')
		head = append(head, line...)
		if len(head) > maxHeadBytes {
			return nil, "", fmt.Errorf("request head exceeds %d bytes", maxHeadBytes)
		}
		if err != nil {
			return nil, "", fmt.Errorf("read request head: %w", err)
		}
		if string(line) == "\r\n" || string(line) == "\n" {
			break
		}
	}
	tr := textproto.NewReader(bufio.NewReader(bytes.NewReader(head)))
	if _, err := tr.ReadLine(); err != nil { // request line
		return nil, "", fmt.Errorf("request line: %w", err)
	}
	header, err := tr.ReadMIMEHeader()
	if err != nil {
		return nil, "", fmt.Errorf("request headers: %w", err)
	}
	return head, header.Get("X-Server-From"), nil
}

// splice forwards traffic between dst and src until both directions end,
// reading the client side through br so bytes buffered during the sniff
// are not lost. The caller closes src; splice closes dst.
func splice(dst, src net.Conn, br *bufio.Reader) {
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, _ = io.Copy(dst, br)
		closeWrite(dst)
	}()
	go func() {
		defer wg.Done()
		_, _ = io.Copy(src, dst)
		closeWrite(src)
	}()
	wg.Wait()
	_ = dst.Close()
}

func closeWrite(conn net.Conn) {
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.CloseWrite()
	}
}
