// Package inproc is the unprivileged in-process fault backend. Each
// member's peer traffic is routed through a TCP proxy in front of its real
// peer listener; a proxy attributes every connection to its sender via the
// raft transport's X-Server-From header and can drop each direction of
// every inter-member link independently. This is the backend tests and
// development use; it needs no root, no cluster and no Docker.
package inproc

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/kvaps-lab/raft-bench/internal/fault"
)

var _ fault.Controller = (*Backend)(nil)

var errClosed = errors.New("backend is closed")

// Backend runs one ingress proxy per member and drives them as a
// fault.Controller. Members are added with AddMember; the member IDs the
// proxies use to attribute connections (the etcd member IDs, as hex
// strings) are registered with SetMemberID once the cluster is up, before
// any fault is applied.
type Backend struct {
	// opMu serializes controller calls so Reset cannot overlap another
	// call; it is never held while waiting for flap loops.
	opMu sync.Mutex

	mu      sync.Mutex
	proxies map[string]*proxy
	ids     map[string]string
	handles map[*handle]struct{}
	flaps   sync.WaitGroup
	closed  bool
}

// New returns an empty backend; add members with AddMember.
func New() *Backend {
	return &Backend{
		proxies: map[string]*proxy{},
		ids:     map[string]string{},
		handles: map[*handle]struct{}{},
	}
}

// AddMember starts a proxy for the member in front of its real peer
// listener at target ("host:port") and returns the proxy's listen
// address, which the member should advertise as its peer URL.
func (b *Backend) AddMember(name, target string) (string, error) {
	if name == "" {
		return "", errors.New("member name: must not be empty")
	}
	if target == "" {
		return "", fmt.Errorf("member %s: target: must not be empty", name)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return "", errClosed
	}
	if _, ok := b.proxies[name]; ok {
		return "", fmt.Errorf("member %s: already added", name)
	}
	p, err := newProxy(name, target)
	if err != nil {
		return "", fmt.Errorf("member %s: %w", name, err)
	}
	b.proxies[name] = p
	return p.addr(), nil
}

// SetMemberID registers the ID a member's connections carry in their
// X-Server-From header (the etcd member ID, as a hex string). Faults
// referencing a member whose ID is not registered fail.
func (b *Backend) SetMemberID(name, id string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.proxies[name]; !ok {
		return fmt.Errorf("member %q: unknown", name)
	}
	if id == "" {
		return fmt.Errorf("member %s: id: must not be empty", name)
	}
	for other, existing := range b.ids {
		if existing == id && other != name {
			return fmt.Errorf("id %s: already registered to member %s", id, other)
		}
	}
	b.ids[name] = id
	return nil
}

// Cut drops both directions of the link between a and b until ctx ends.
func (b *Backend) Cut(ctx context.Context, a, peer string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if a == peer {
		return fmt.Errorf("cut: a and b must differ, both are %q", a)
	}
	return b.applyStatic(ctx, "cut", []link{{from: a, to: peer}, {from: peer, to: a}})
}

// CutDirection drops traffic from one member to the other until ctx ends.
func (b *Backend) CutDirection(ctx context.Context, from, to string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if from == to {
		return fmt.Errorf("cut-direction: from and to must differ, both are %q", from)
	}
	return b.applyStatic(ctx, "cut-direction", []link{{from: from, to: to}})
}

// Isolate cuts member off from each of peers, in both directions, until
// ctx ends. An empty peers cuts member off from every other member.
func (b *Backend) Isolate(ctx context.Context, member string, peers []string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.opMu.Lock()
	defer b.opMu.Unlock()
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return errClosed
	}
	if _, ok := b.proxies[member]; !ok {
		b.mu.Unlock()
		return fmt.Errorf("isolate: unknown member %q", member)
	}
	if len(peers) == 0 {
		for name := range b.proxies {
			if name != member {
				peers = append(peers, name)
			}
		}
	}
	links := make([]link, 0, 2*len(peers))
	seen := map[string]bool{}
	for _, p := range peers {
		if p == member {
			b.mu.Unlock()
			return fmt.Errorf("isolate: member %q must not appear in peers", member)
		}
		if seen[p] {
			b.mu.Unlock()
			return fmt.Errorf("isolate: peers must not contain duplicates: %v", peers)
		}
		seen[p] = true
		links = append(links, link{from: member, to: p}, link{from: p, to: member})
	}
	h, err := b.applyLocked("isolate", links)
	b.mu.Unlock()
	if err != nil {
		return err
	}
	go h.watch(ctx)
	return nil
}

// Flap repeatedly cuts and restores the link between a and b until ctx
// ends, staying down for down and up for up, starting with a down phase.
func (b *Backend) Flap(ctx context.Context, a, peer string, down, up time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if a == peer {
		return fmt.Errorf("flap: a and b must differ, both are %q", a)
	}
	if down <= 0 {
		return fmt.Errorf("flap: down must be > 0, got %s", down)
	}
	if up <= 0 {
		return fmt.Errorf("flap: up must be > 0, got %s", up)
	}
	b.opMu.Lock()
	defer b.opMu.Unlock()
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return errClosed
	}
	links, err := b.resolveLocked([]link{{from: a, to: peer}, {from: peer, to: a}})
	if err != nil {
		b.mu.Unlock()
		return fmt.Errorf("flap: %w", err)
	}
	h := &handle{b: b, stop: make(chan struct{})}
	b.handles[h] = struct{}{}
	b.flaps.Add(1)
	b.mu.Unlock()
	go b.flapLoop(ctx, h, links, down, up)
	return nil
}

// Reset removes every fault in effect and waits for the links to be
// restored.
func (b *Backend) Reset(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.opMu.Lock()
	defer b.opMu.Unlock()
	b.mu.Lock()
	hs := slices.Collect(maps.Keys(b.handles))
	b.mu.Unlock()
	for _, h := range hs {
		h.release()
	}
	b.flaps.Wait()
	return nil
}

// Close stops the proxies and releases every fault. The backend cannot be
// used afterwards.
func (b *Backend) Close() {
	b.opMu.Lock()
	defer b.opMu.Unlock()
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	b.closed = true
	hs := slices.Collect(maps.Keys(b.handles))
	ps := slices.Collect(maps.Values(b.proxies))
	b.mu.Unlock()
	for _, h := range hs {
		h.release()
	}
	b.flaps.Wait()
	for _, p := range ps {
		p.close()
	}
}

// applyStatic applies a fault that holds its links cut until released.
func (b *Backend) applyStatic(ctx context.Context, op string, links []link) error {
	b.opMu.Lock()
	defer b.opMu.Unlock()
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return errClosed
	}
	h, err := b.applyLocked(op, links)
	b.mu.Unlock()
	if err != nil {
		return err
	}
	go h.watch(ctx)
	return nil
}

// link is one directed link, from one member to another.
type link struct{ from, to string }

// proxyCut is a resolved link: the destination's proxy and the sender's ID.
type proxyCut struct {
	p   *proxy
	src string
}

// applyLocked resolves links, cuts them and registers the fault's handle.
// b.mu must be held.
func (b *Backend) applyLocked(op string, links []link) (*handle, error) {
	resolved, err := b.resolveLocked(links)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", op, err)
	}
	for _, rc := range resolved {
		rc.p.cutLink(rc.src)
	}
	h := &handle{
		b:    b,
		stop: make(chan struct{}),
		restore: func() {
			for _, rc := range resolved {
				rc.p.uncutLink(rc.src)
			}
		},
	}
	b.handles[h] = struct{}{}
	return h, nil
}

// resolveLocked maps directed links to their proxies and sender IDs.
// b.mu must be held.
func (b *Backend) resolveLocked(links []link) ([]proxyCut, error) {
	resolved := make([]proxyCut, 0, len(links))
	for _, l := range links {
		p, ok := b.proxies[l.to]
		if !ok {
			return nil, fmt.Errorf("unknown member %q", l.to)
		}
		src, ok := b.ids[l.from]
		if !ok {
			return nil, fmt.Errorf("member %q: id not registered", l.from)
		}
		resolved = append(resolved, proxyCut{p: p, src: src})
	}
	return resolved, nil
}

func (b *Backend) flapLoop(ctx context.Context, h *handle, links []proxyCut, down, up time.Duration) {
	defer b.flaps.Done()
	cut := false
	defer func() {
		if cut {
			for _, rc := range links {
				rc.p.uncutLink(rc.src)
			}
		}
		h.release()
	}()
	for {
		select {
		case <-ctx.Done():
			return
		case <-h.stop:
			return
		default:
		}
		for _, rc := range links {
			rc.p.cutLink(rc.src)
		}
		cut = true
		if !waitPhase(ctx, h.stop, down) {
			return
		}
		for _, rc := range links {
			rc.p.uncutLink(rc.src)
		}
		cut = false
		if !waitPhase(ctx, h.stop, up) {
			return
		}
	}
}

// waitPhase waits out one flap phase; it reports false when the flap must
// end instead.
func waitPhase(ctx context.Context, stop <-chan struct{}, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-stop:
		return false
	case <-timer.C:
		return true
	}
}

// handle tracks one applied fault so its context watcher and Reset can
// release it exactly once.
type handle struct {
	b       *Backend
	stop    chan struct{}
	once    sync.Once
	restore func() // nil for flaps; the flap loop restores its own links
}

// release ends the fault; it is idempotent and safe for concurrent use.
func (h *handle) release() {
	h.once.Do(func() {
		close(h.stop)
		h.b.mu.Lock()
		delete(h.b.handles, h)
		restore := h.restore
		h.b.mu.Unlock()
		if restore != nil {
			restore()
		}
	})
}

// watch releases the fault when its context ends.
func (h *handle) watch(ctx context.Context) {
	select {
	case <-ctx.Done():
		h.release()
	case <-h.stop:
	}
}
