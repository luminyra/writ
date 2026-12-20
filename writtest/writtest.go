// Package writtest helps test use cases built with github.com/luminyra/writ
// without a database: [Repo] keeps aggregates in memory with the same
// version checks as a SQL repository, and [Recorder] stands in for the
// outbox, keeping the events of the commands that succeeded.
//
// To control the time that writ.Root.Record stamps on events, run the test
// in a testing/synctest bubble, or set EventMeta.At in the domain method.
package writtest

import (
	"context"
	"slices"
	"sync"
	"testing"

	"github.com/luminyra/writ"
)

// Repo is an in-memory repository of the aggregates of type *T, for tests
// of use cases. It stores a shallow copy of each aggregate it saves and
// returns a shallow copy from Load, so a command changes nothing until it
// saves, and two commands that load the same version conflict as they do
// on a database. Fields of T that are slices or maps are shared between
// the copies; replace them rather than modify them in place, or keep them
// out of the test.
//
// Writes are not transactional: a save stays when the command fails
// afterwards. Repo is safe for concurrent use.
type Repo[T any, P interface {
	*T
	writ.Aggregate
}] struct {
	kind string

	mu     sync.Mutex
	stored map[string]T
	events []writ.Event
}

// NewRepo returns an empty repository of the aggregates of kind, such as
// NewRepo[Order]("order"). The kind appears in its errors.
func NewRepo[T any, P interface {
	*T
	writ.Aggregate
}](kind string) *Repo[T, P] {
	return &Repo[T, P]{kind: kind, stored: make(map[string]T)}
}

// Load returns a copy of the aggregate with id, or an error matching
// writ.ErrNotFound.
func (r *Repo[T, P]) Load(_ context.Context, id string) (P, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	a, ok := r.stored[id]
	if !ok {
		return nil, writ.NotFound(r.kind, id)
	}
	return &a, nil
}

// Save stores a copy of a, as a SQL repository would: it inserts a new
// aggregate, at version zero, and updates one only if it is still at the
// version it was loaded at; otherwise it returns an error matching
// writ.ErrConflict. It then calls writ.Track, which moves a to its next
// version and hands its events to the command's collector, if any, and
// keeps the events for [Repo.Events].
func (r *Repo[T, P]) Save(ctx context.Context, a P) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	id, version := writ.IDOf(a), writ.VersionOf(a)
	stored, exists := r.stored[id]
	if exists && writ.VersionOf(P(&stored)) != version || !exists && version != 0 {
		return writ.Conflict(r.kind, id, version)
	}
	var c writ.Collector
	writ.Track(writ.Collect(ctx, &c), a)
	events := c.Take()
	writ.Raise(ctx, events...)
	r.events = append(r.events, events...)
	r.stored[id] = *a
	return nil
}

// Put stores a as it is, without version checks or events, to set up a
// test.
func (r *Repo[T, P]) Put(a P) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stored[writ.IDOf(a)] = *a
}

// Len returns the number of stored aggregates.
func (r *Repo[T, P]) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.stored)
}

// Events returns the events of every aggregate the repository saved, in
// order, including those of commands that later failed.
func (r *Repo[T, P]) Events() []writ.Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.events)
}

// Recorder stands in for the outbox of github.com/luminyra/writ/writsql:
// its [Recorder.Middleware] keeps the events of the commands that succeed
// and drops those of the commands that fail, as a rollback would. The zero
// value is ready to use and safe for concurrent use.
type Recorder struct {
	mu     sync.Mutex
	events []writ.Event
}

// Middleware collects the events that each call's repositories track,
// with writ.Track, and keeps them when the call returns nil.
func (r *Recorder) Middleware() writ.Middleware {
	return func(ctx context.Context, _ writ.Call, next func(context.Context) error) error {
		var c writ.Collector
		if err := next(writ.Collect(ctx, &c)); err != nil {
			return err
		}
		r.mu.Lock()
		r.events = append(r.events, c.Take()...)
		r.mu.Unlock()
		return nil
	}
}

// Events returns the events recorded so far.
func (r *Recorder) Events() []writ.Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.events)
}

// Take returns the events recorded so far and forgets them, so that a
// test can check the events of each command in turn.
func (r *Recorder) Take() []writ.Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	events := r.events
	r.events = nil
	return events
}

// Names returns the names of events, in order.
func Names(events []writ.Event) []string {
	names := make([]string, len(events))
	for i, e := range events {
		names[i] = e.EventName()
	}
	return names
}

// Find returns the first of events of type E, such as
// Find[*OrderPlaced](events).
func Find[E writ.Event](events []writ.Event) (E, bool) {
	for _, e := range events {
		if found, ok := e.(E); ok {
			return found, true
		}
	}
	var zero E
	return zero, false
}

// AssertNames fails t unless events have exactly the names, in order.
func AssertNames(t testing.TB, events []writ.Event, names ...string) {
	t.Helper()
	if got := Names(events); !slices.Equal(got, names) {
		t.Errorf("events %q, want %q", got, names)
	}
}
