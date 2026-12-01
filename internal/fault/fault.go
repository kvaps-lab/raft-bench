// Package fault defines the network-fault controller a run drives to
// partition the cluster network, and the contract every backend implements.
// Backends live in subpackages: inproc (unprivileged, in-process TCP
// proxies, used by tests and development) and, later, nft (real hosts,
// needs root).
//
// A fault is applied by calling the method for its op. The call returns
// once the fault is in effect; the fault then stays in effect until the
// passed context is canceled or Reset is called, whichever comes first,
// and the backend restores the affected links. Faults on overlapping links
// compose: a link is whole only when every fault holding it cut has ended.
//
// If ctx is already canceled when a method is called, the method returns
// ctx.Err() and changes nothing.
//
// The methods are safe for concurrent use, except that Reset must not
// overlap any other call.
package fault

import (
	"context"
	"time"
)

// Controller applies network faults between cluster members. Members are
// named as in the scenario document ("m1".."mN"); resolving the special
// name "leader" is the caller's job.
type Controller interface {
	// Cut drops both directions of the link between a and b.
	Cut(ctx context.Context, a, b string) error
	// CutDirection drops traffic from one member to the other only; the
	// reverse direction stays up.
	CutDirection(ctx context.Context, from, to string) error
	// Isolate cuts member off from each of peers in both directions. An
	// empty peers cuts member off from every other member.
	Isolate(ctx context.Context, member string, peers []string) error
	// Flap repeatedly cuts and restores the link between a and b, in both
	// directions: down for the down duration, up for the up duration,
	// starting with a down phase, until ctx ends. The link is left
	// restored when the flap ends.
	Flap(ctx context.Context, a, b string, down, up time.Duration) error
	// Reset removes every fault in effect, stops any flapping, and waits
	// for the links to be restored.
	Reset(ctx context.Context) error
}
