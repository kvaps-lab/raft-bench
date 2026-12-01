package inproc

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// target is a fake member peer listener: an HTTP server that records every
// request it receives. It stands in for the raft transport of one member.
type target struct {
	srv *httptest.Server

	mu   sync.Mutex
	reqs []recordedRequest
}

type recordedRequest struct {
	from   string
	method string
	path   string
	body   string
}

func newTarget(t *testing.T) *target {
	t.Helper()
	tg := &target{}
	tg.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, "bad body", http.StatusBadRequest)
			return
		}
		tg.mu.Lock()
		tg.reqs = append(tg.reqs, recordedRequest{
			from:   r.Header.Get("X-Server-From"),
			method: r.Method,
			path:   r.URL.Path,
			body:   string(body),
		})
		tg.mu.Unlock()
		if r.URL.Path == "/big" {
			_, _ = w.Write([]byte(strings.Repeat("x", 8192)))
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(tg.srv.Close)
	return tg
}

func (tg *target) addr() string {
	return strings.TrimPrefix(tg.srv.URL, "http://")
}

// countFrom returns how many recorded requests carry the given
// X-Server-From value.
func (tg *target) countFrom(from string) int {
	tg.mu.Lock()
	defer tg.mu.Unlock()
	n := 0
	for _, r := range tg.reqs {
		if r.from == from {
			n++
		}
	}
	return n
}

func (tg *target) lastRequest(t *testing.T) recordedRequest {
	t.Helper()
	tg.mu.Lock()
	defer tg.mu.Unlock()
	if len(tg.reqs) == 0 {
		t.Fatal("target received no requests")
	}
	return tg.reqs[len(tg.reqs)-1]
}

// newBackend builds a backend with n members named m1..mN, each fronting
// its own target, with member IDs "id-m1".."id-mN" registered. It returns
// the backend, the targets and the proxy addresses by member name.
func newBackend(t *testing.T, n int) (*Backend, map[string]*target, map[string]string) {
	t.Helper()
	b := New()
	t.Cleanup(b.Close)
	targets := map[string]*target{}
	addrs := map[string]string{}
	for i := 1; i <= n; i++ {
		name := fmt.Sprintf("m%d", i)
		tg := newTarget(t)
		addr, err := b.AddMember(name, tg.addr())
		if err != nil {
			t.Fatalf("AddMember(%s): %v", name, err)
		}
		if err := b.SetMemberID(name, "id-"+name); err != nil {
			t.Fatalf("SetMemberID(%s): %v", name, err)
		}
		targets[name] = tg
		addrs[name] = addr
	}
	return b, targets, addrs
}

// roundTrip sends one request with the given X-Server-From through the
// proxy at addr and returns nil when a 204 response arrives.
func roundTrip(addr, from string, timeout time.Duration) error {
	conn, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer func() { _ = conn.Close() }()
	if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
		return err
	}
	if err := writeRequest(conn, from, "/raft", "abc"); err != nil {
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

func writeRequest(conn net.Conn, from, path, body string) error {
	_, err := fmt.Fprintf(conn,
		"POST %s HTTP/1.1\r\nHost: peer\r\nX-Server-From: %s\r\nContent-Length: %d\r\n\r\n%s",
		path, from, len(body), body)
	if err != nil {
		return fmt.Errorf("write request: %w", err)
	}
	return nil
}

// openRaw opens a connection through the proxy, performs one request and
// returns the connection with its reader, positioned after the response,
// for tests that need control over the connection's lifetime.
func openRaw(t *testing.T, addr, from string) (net.Conn, *bufio.Reader) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if err := writeRequest(conn, from, "/raft", "abc"); err != nil {
		t.Fatalf("write: %v", err)
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("status %d", resp.StatusCode)
	}
	return conn, br
}

// assertClosed fails unless reading from conn fails quickly with something
// other than a timeout, i.e. the proxy really closed it.
func assertClosed(t *testing.T, conn net.Conn) {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	_, err := conn.Read(make([]byte, 1))
	if err == nil {
		t.Fatal("connection still open, want closed")
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		t.Fatalf("connection not closed by the proxy: %v", err)
	}
}

// requireLink fails unless a request from `from` through addr succeeds.
func requireLink(t *testing.T, addr, from string) {
	t.Helper()
	if err := roundTrip(addr, from, 2*time.Second); err != nil {
		t.Fatalf("link from %s through %s: %v", from, addr, err)
	}
}

// requireNoLink fails unless a request from `from` through addr fails.
func requireNoLink(t *testing.T, addr, from string) {
	t.Helper()
	if err := roundTrip(addr, from, 2*time.Second); err == nil {
		t.Fatalf("link from %s through %s: want cut, got through", from, addr)
	}
}

func TestCutBothDirections(t *testing.T) {
	b, targets, addrs := newBackend(t, 3)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := b.Cut(ctx, "m1", "m2"); err != nil {
		t.Fatalf("Cut: %v", err)
	}
	requireNoLink(t, addrs["m2"], "id-m1")
	requireNoLink(t, addrs["m1"], "id-m2")
	// Unaffected links stay up.
	requireLink(t, addrs["m3"], "id-m1")
	requireLink(t, addrs["m1"], "id-m3")
	requireLink(t, addrs["m3"], "id-m2")

	cancel()
	requireLink(t, addrs["m2"], "id-m1")
	requireLink(t, addrs["m1"], "id-m2")
	if got := targets["m2"].countFrom("id-m1"); got != 1 {
		t.Fatalf("m2 saw %d requests from m1, want 1 (the restored one)", got)
	}
}

func TestCutClosesExistingConnections(t *testing.T) {
	b, _, addrs := newBackend(t, 2)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	conn, _ := openRaw(t, addrs["m2"], "id-m1")
	defer func() { _ = conn.Close() }()
	other, _ := openRaw(t, addrs["m2"], "id-m3")
	defer func() { _ = other.Close() }()

	if err := b.Cut(ctx, "m1", "m2"); err != nil {
		t.Fatalf("Cut: %v", err)
	}
	assertClosed(t, conn)
	// A connection from another member survives.
	if err := writeRequest(other, "id-m3", "/raft", "xyz"); err != nil {
		t.Fatalf("write on surviving conn: %v", err)
	}
}

func TestCutDirection(t *testing.T) {
	b, _, addrs := newBackend(t, 2)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := b.CutDirection(ctx, "m1", "m2"); err != nil {
		t.Fatalf("CutDirection: %v", err)
	}
	requireNoLink(t, addrs["m2"], "id-m1")
	requireLink(t, addrs["m1"], "id-m2")

	cancel()
	requireLink(t, addrs["m2"], "id-m1")
}

func TestIsolateListedPeers(t *testing.T) {
	b, _, addrs := newBackend(t, 3)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := b.Isolate(ctx, "m1", []string{"m3"}); err != nil {
		t.Fatalf("Isolate: %v", err)
	}
	requireNoLink(t, addrs["m3"], "id-m1")
	requireNoLink(t, addrs["m1"], "id-m3")
	requireLink(t, addrs["m2"], "id-m1")
	requireLink(t, addrs["m1"], "id-m2")
	requireLink(t, addrs["m3"], "id-m2")
}

func TestIsolateAllOthers(t *testing.T) {
	b, _, addrs := newBackend(t, 3)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := b.Isolate(ctx, "m1", nil); err != nil {
		t.Fatalf("Isolate: %v", err)
	}
	requireNoLink(t, addrs["m2"], "id-m1")
	requireNoLink(t, addrs["m1"], "id-m2")
	requireNoLink(t, addrs["m3"], "id-m1")
	requireNoLink(t, addrs["m1"], "id-m3")
	requireLink(t, addrs["m3"], "id-m2")
	requireLink(t, addrs["m2"], "id-m3")
}

func TestFaultEndsWithContext(t *testing.T) {
	b, _, addrs := newBackend(t, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()

	if err := b.Cut(ctx, "m1", "m2"); err != nil {
		t.Fatalf("Cut: %v", err)
	}
	requireNoLink(t, addrs["m2"], "id-m1")

	deadline := time.Now().Add(3 * time.Second)
	for {
		if err := roundTrip(addrs["m2"], "id-m1", 500*time.Millisecond); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("link not restored after the fault context ended")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestOverlappingFaultsCompose(t *testing.T) {
	b, _, addrs := newBackend(t, 3)
	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()

	if err := b.Cut(ctx1, "m1", "m2"); err != nil {
		t.Fatalf("Cut: %v", err)
	}
	if err := b.Isolate(ctx2, "m1", []string{"m2"}); err != nil {
		t.Fatalf("Isolate: %v", err)
	}
	requireNoLink(t, addrs["m2"], "id-m1")

	cancel1()
	requireNoLink(t, addrs["m2"], "id-m1")
	requireNoLink(t, addrs["m1"], "id-m2")

	cancel2()
	requireLink(t, addrs["m2"], "id-m1")
	requireLink(t, addrs["m1"], "id-m2")
}

func TestFlap(t *testing.T) {
	b, _, addrs := newBackend(t, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 700*time.Millisecond)
	defer cancel()

	if err := b.Flap(ctx, "m1", "m2", 150*time.Millisecond, 150*time.Millisecond); err != nil {
		t.Fatalf("Flap: %v", err)
	}

	// Sample the link for the flap's lifetime and count phase changes.
	var sawDead, sawAlive bool
	transitions := 0
	prev := true
	deadline := time.Now().Add(700 * time.Millisecond)
	for time.Now().Before(deadline) {
		alive := roundTrip(addrs["m2"], "id-m1", 300*time.Millisecond) == nil
		if alive {
			sawAlive = true
		} else {
			sawDead = true
		}
		if alive != prev {
			transitions++
			prev = alive
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !sawDead || !sawAlive {
		t.Fatalf("flapping link: sawDead=%v sawAlive=%v, want both", sawDead, sawAlive)
	}
	if transitions < 2 {
		t.Fatalf("flapping link: %d phase transitions, want >= 2", transitions)
	}

	// After the flap's context ends the link stays restored.
	time.Sleep(100 * time.Millisecond)
	requireLink(t, addrs["m2"], "id-m1")
	requireLink(t, addrs["m1"], "id-m2")
	time.Sleep(400 * time.Millisecond) // longer than a down+up cycle
	requireLink(t, addrs["m2"], "id-m1")
}

func TestReset(t *testing.T) {
	b, _, addrs := newBackend(t, 3)
	ctx := context.Background()

	if err := b.Cut(ctx, "m1", "m2"); err != nil {
		t.Fatalf("Cut: %v", err)
	}
	if err := b.CutDirection(ctx, "m2", "m3"); err != nil {
		t.Fatalf("CutDirection: %v", err)
	}
	if err := b.Flap(ctx, "m1", "m3", 100*time.Millisecond, 100*time.Millisecond); err != nil {
		t.Fatalf("Flap: %v", err)
	}
	requireNoLink(t, addrs["m2"], "id-m1")
	requireNoLink(t, addrs["m3"], "id-m2")

	if err := b.Reset(context.Background()); err != nil {
		t.Fatalf("Reset: %v", err)
	}
	requireLink(t, addrs["m2"], "id-m1")
	requireLink(t, addrs["m1"], "id-m2")
	requireLink(t, addrs["m3"], "id-m2")
	requireLink(t, addrs["m2"], "id-m3")
	requireLink(t, addrs["m3"], "id-m1")

	// The flap must not resume after Reset.
	time.Sleep(300 * time.Millisecond)
	requireLink(t, addrs["m3"], "id-m1")
	requireLink(t, addrs["m1"], "id-m3")
}

func TestControllerErrors(t *testing.T) {
	b, _, _ := newBackend(t, 2)
	ctx := context.Background()

	// A member whose ID was never registered cannot take part in faults.
	if _, err := b.AddMember("m3", newTarget(t).addr()); err != nil {
		t.Fatalf("AddMember: %v", err)
	}

	canceled, cancel := context.WithCancel(context.Background())
	cancel()

	cases := []struct {
		name string
		call func() error
	}{
		{"cut unknown member", func() error { return b.Cut(ctx, "m1", "m9") }},
		{"cut unregistered id", func() error { return b.Cut(ctx, "m1", "m3") }},
		{"cut same member", func() error { return b.Cut(ctx, "m1", "m1") }},
		{"cut canceled ctx", func() error { return b.Cut(canceled, "m1", "m2") }},
		{"direction unknown member", func() error { return b.CutDirection(ctx, "m9", "m1") }},
		{"direction same member", func() error { return b.CutDirection(ctx, "m1", "m1") }},
		{"isolate unknown member", func() error { return b.Isolate(ctx, "m9", nil) }},
		{"isolate unknown peer", func() error { return b.Isolate(ctx, "m1", []string{"m9"}) }},
		{"isolate member in peers", func() error { return b.Isolate(ctx, "m1", []string{"m1"}) }},
		{"isolate duplicate peers", func() error { return b.Isolate(ctx, "m1", []string{"m2", "m2"}) }},
		{"flap same member", func() error { return b.Flap(ctx, "m1", "m1", time.Second, time.Second) }},
		{"flap zero down", func() error { return b.Flap(ctx, "m1", "m2", 0, time.Second) }},
		{"flap negative up", func() error { return b.Flap(ctx, "m1", "m2", time.Second, -time.Second) }},
		{"set id unknown member", func() error { return b.SetMemberID("m9", "id-m9") }},
		{"set id empty", func() error { return b.SetMemberID("m1", "") }},
		{"set id duplicate", func() error { return b.SetMemberID("m2", "id-m1") }},
		{"add duplicate member", func() error { _, err := b.AddMember("m1", "127.0.0.1:1"); return err }},
		{"add empty name", func() error { _, err := b.AddMember("", "127.0.0.1:1"); return err }},
		{"add empty target", func() error { _, err := b.AddMember("m4", ""); return err }},
		{"reset canceled ctx", func() error { return b.Reset(canceled) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.call(); err == nil {
				t.Fatal("want error, got nil")
			}
		})
	}

	// The canceled-ctx cut above must not have applied a fault.
	requireLink(t, mustAddr(t, b, "m2"), "id-m1")
}

func mustAddr(t *testing.T, b *Backend, name string) string {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	p, ok := b.proxies[name]
	if !ok {
		t.Fatalf("no proxy for %s", name)
	}
	return p.addr()
}

func TestConcurrentUse(t *testing.T) {
	b, _, addrs := newBackend(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 600*time.Millisecond)
	defer cancel()

	var wg sync.WaitGroup
	stop := make(chan struct{})

	// Traffic from every member to every proxy.
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			from := fmt.Sprintf("id-m%d", i%3+1)
			addr := addrs[fmt.Sprintf("m%d", (i+1)%3+1)]
			for {
				select {
				case <-stop:
					return
				default:
				}
				_ = roundTrip(addr, from, 200*time.Millisecond)
			}
		}(i)
	}

	// Short-lived cuts on every pair.
	pairs := [][2]string{{"m1", "m2"}, {"m2", "m3"}, {"m1", "m3"}}
	for i, pair := range pairs {
		wg.Add(1)
		go func(i int, pair [2]string) {
			defer wg.Done()
			for ctx.Err() == nil {
				fctx, fcancel := context.WithTimeout(ctx, 40*time.Millisecond)
				_ = b.Cut(fctx, pair[0], pair[1])
				time.Sleep(60 * time.Millisecond)
				fcancel()
			}
		}(i, pair)
	}

	if err := b.Flap(ctx, "m1", "m2", 30*time.Millisecond, 30*time.Millisecond); err != nil {
		t.Fatalf("Flap: %v", err)
	}

	<-ctx.Done()
	close(stop)
	wg.Wait()

	if err := b.Reset(context.Background()); err != nil {
		t.Fatalf("Reset: %v", err)
	}
	requireLink(t, addrs["m2"], "id-m1")
	requireLink(t, addrs["m3"], "id-m2")
}
