package inproc

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestProxyForwardsRequests(t *testing.T) {
	_, targets, addrs := newBackend(t, 1)

	body := strings.Repeat("y", 8192) // larger than one buffered read
	if err := roundTripBody(addrs["m1"], "id-m1", "/raft", body, 2*time.Second); err != nil {
		t.Fatalf("roundTrip: %v", err)
	}
	req := targets["m1"].lastRequest(t)
	if req.method != http.MethodPost || req.path != "/raft" {
		t.Fatalf("got %s %s, want POST /raft", req.method, req.path)
	}
	if req.from != "id-m1" {
		t.Fatalf("from = %q, want id-m1", req.from)
	}
	if req.body != body {
		t.Fatalf("body: got %d bytes, want %d intact", len(req.body), len(body))
	}
}

func TestProxyForwardsResponses(t *testing.T) {
	_, _, addrs := newBackend(t, 1)

	conn, err := net.DialTimeout("tcp", addrs["m1"], 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.Close() }()
	if err := conn.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := writeRequest(conn, "id-m1", "/big", "abc"); err != nil {
		t.Fatalf("write: %v", err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	if len(body) != 8192 {
		t.Fatalf("response body: got %d bytes, want 8192", len(body))
	}
}

func TestProxyKeepAlive(t *testing.T) {
	_, targets, addrs := newBackend(t, 1)

	conn, br := openRaw(t, addrs["m1"], "id-m1")
	defer func() { _ = conn.Close() }()

	// A second request on the same connection must pass through untouched.
	if err := conn.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := writeRequest(conn, "id-m1", "/raft", "second"); err != nil {
		t.Fatalf("write second: %v", err)
	}
	resp, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatalf("read second response: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("second request status %d", resp.StatusCode)
	}
	if got := targets["m1"].countFrom("id-m1"); got != 2 {
		t.Fatalf("target saw %d requests, want 2", got)
	}
}

func TestProxyForwardsWithoutFromHeader(t *testing.T) {
	_, targets, addrs := newBackend(t, 1)

	conn, err := net.DialTimeout("tcp", addrs["m1"], 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.Close() }()
	if err := conn.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := fmt.Fprintf(conn, "GET /version HTTP/1.1\r\nHost: peer\r\n\r\n"); err != nil {
		t.Fatalf("write: %v", err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if got := targets["m1"].countFrom(""); got != 1 {
		t.Fatalf("target saw %d requests without From, want 1", got)
	}
}

func TestProxySurvivesGarbage(t *testing.T) {
	_, _, addrs := newBackend(t, 1)

	// A request line the peer listener will reject; the proxy forwards it
	// blindly and stays healthy.
	conn, err := net.DialTimeout("tcp", addrs["m1"], 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if _, err := fmt.Fprintf(conn, "GARBAGE\r\n\r\n"); err != nil {
		t.Fatalf("write garbage: %v", err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	_, _ = http.ReadResponse(bufio.NewReader(conn), nil) // 400 or EOF, either way no hang
	_ = conn.Close()

	requireLink(t, addrs["m1"], "id-m1")
}

func TestProxyRejectsOversizedHead(t *testing.T) {
	_, targets, addrs := newBackend(t, 1)

	conn, err := net.DialTimeout("tcp", addrs["m1"], 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.Close() }()
	if err := conn.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	huge := "POST /raft HTTP/1.1\r\nX-Pad: " + strings.Repeat("a", maxHeadBytes+1) + "\r\n\r\n"
	if _, err := fmt.Fprint(conn, huge); err != nil {
		t.Fatalf("write: %v", err)
	}
	_, err = conn.Read(make([]byte, 1))
	if err == nil {
		t.Fatal("oversized head: connection open, want closed")
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		t.Fatalf("oversized head: connection not closed: %v", err)
	}
	if got := targets["m1"].countFrom(""); got != 0 {
		t.Fatalf("target saw %d requests, want 0", got)
	}
	requireLink(t, addrs["m1"], "id-m1")
}

func TestProxySniffTimeout(t *testing.T) {
	// Shrink the sniff deadline so the test does not wait for the default.
	b := New()
	t.Cleanup(b.Close)
	tg := newTarget(t)
	addr, err := b.AddMember("m1", tg.addr())
	if err != nil {
		t.Fatalf("AddMember: %v", err)
	}
	b.mu.Lock()
	b.proxies["m1"].setSniffTimeout(100 * time.Millisecond)
	b.mu.Unlock()

	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.Close() }()
	// Send a partial head and go silent; the proxy must give up and close.
	if _, err := fmt.Fprintf(conn, "POST /raft HTTP/1.1\r\nX-Server-From: id-m1\r\n"); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	_, err = conn.Read(make([]byte, 1))
	if err == nil {
		t.Fatal("silent client: connection open, want closed")
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		t.Fatalf("silent client: connection not closed: %v", err)
	}
}

// roundTripBody is roundTrip with a caller-chosen body.
func roundTripBody(addr, from, path, body string, timeout time.Duration) error {
	conn, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer func() { _ = conn.Close() }()
	if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
		return err
	}
	if err := writeRequest(conn, from, path, body); err != nil {
		return err
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		return fmt.Errorf("read response: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		return fmt.Errorf("read body: %w", err)
	}
	if resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("status %d", resp.StatusCode)
	}
	return nil
}
