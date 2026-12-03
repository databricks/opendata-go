package buffer

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/opendata-oss/opendata-go/objstore"
)

// lostReplyStore applies the next PutIfMatch and then returns errAfter
// (a lost reply, or the SDK's resend answered with 412).
type lostReplyStore struct {
	objstore.ObjectStore
	armed    bool
	errAfter error
	between  func() // runs after the lost-reply PUT is applied
	gets     int
}

func (s *lostReplyStore) Get(ctx context.Context, p string) (objstore.GetResult, error) {
	s.gets++
	return s.ObjectStore.Get(ctx, p)
}

func (s *lostReplyStore) PutIfMatch(ctx context.Context, p string, d []byte, v *objstore.Version) error {
	if !s.armed {
		return s.ObjectStore.PutIfMatch(ctx, p, d, v)
	}
	s.armed = false
	if err := s.ObjectStore.PutIfMatch(ctx, p, d, v); err != nil {
		return err
	}
	if s.between != nil {
		s.between()
	}
	return s.errAfter
}

// beforePutStore runs a hook before the first PutIfMatch (a genuine conflict).
type beforePutStore struct {
	objstore.ObjectStore
	before func()
	done   bool
}

func (s *beforePutStore) PutIfMatch(ctx context.Context, p string, d []byte, v *objstore.Version) error {
	if !s.done {
		s.done = true
		s.before()
	}
	return s.ObjectStore.PutIfMatch(ctx, p, d, v)
}

func enq(t *testing.T, e *manifestEnqueuer, st *enqueueState, locs ...string) (int, error) {
	t.Helper()
	items := make([]enqueueItem, len(locs))
	for i, l := range locs {
		items[i] = enqueueItem{Location: l}
	}
	return e.enqueueBatch(context.Background(), items, st)
}

func mustEnq(t *testing.T, e *manifestEnqueuer, locs ...string) {
	t.Helper()
	if _, err := enq(t, e, nil, locs...); err != nil {
		t.Fatal(err)
	}
}

func checkManifest(t *testing.T, st objstore.ObjectStore, want ...string) {
	t.Helper()
	r, err := st.Get(context.Background(), "m")
	if err != nil {
		t.Fatal(err)
	}
	es, err := DecodeManifestEntries(r.Data)
	if err != nil {
		t.Fatal(err)
	}
	if len(es) != len(want) {
		t.Fatalf("entries = %d, want %v", len(es), want)
	}
	for i, e := range es {
		if e.Location != want[i] || e.Sequence != uint64(i) {
			t.Fatalf("entry %d = (%s,%d), want (%s,%d)", i, e.Location, e.Sequence, want[i], i)
		}
	}
}

func TestEnqueueDedupLostReplyThen412(t *testing.T) {
	mem := objstore.NewInMemory()
	mustEnq(t, newManifestEnqueuer(mem, "m"), "seed")
	st := &lostReplyStore{ObjectStore: mem, armed: true, errAfter: objstore.ErrPreconditionFailed}
	c, err := enq(t, newManifestEnqueuer(st, "m"), nil, "a", "b")
	if err != nil || c != 1 {
		t.Fatalf("c=%d err=%v", c, err)
	}
	checkManifest(t, mem, "seed", "a", "b")
}

func TestEnqueueDedupLostReplyWithInterleavedProducer(t *testing.T) {
	mem := objstore.NewInMemory()
	mustEnq(t, newManifestEnqueuer(mem, "m"), "seed")
	other := newManifestEnqueuer(mem, "m")
	st := &lostReplyStore{ObjectStore: mem, armed: true, errAfter: objstore.ErrPreconditionFailed,
		between: func() { mustEnq(t, other, "x") }}
	if _, err := enq(t, newManifestEnqueuer(st, "m"), nil, "a"); err != nil {
		t.Fatal(err)
	}
	checkManifest(t, mem, "seed", "a", "x")
}

func TestEnqueueDedupOuterRetryAfterAppliedPlainError(t *testing.T) {
	mem := objstore.NewInMemory()
	mustEnq(t, newManifestEnqueuer(mem, "m"), "seed")
	st := &lostReplyStore{ObjectStore: mem, armed: true, errAfter: errors.New("timeout")}
	e := newManifestEnqueuer(st, "m")
	var state enqueueState
	if _, err := enq(t, e, &state, "a", "b"); err == nil {
		t.Fatal("expected error")
	}
	if _, err := enq(t, e, &state, "a", "b"); err != nil {
		t.Fatal(err)
	}
	checkManifest(t, mem, "seed", "a", "b")
}

func TestEnqueueGenuineConflictAppendsOnce(t *testing.T) {
	mem := objstore.NewInMemory()
	mustEnq(t, newManifestEnqueuer(mem, "m"), "seed")
	other := newManifestEnqueuer(mem, "m")
	st := &beforePutStore{ObjectStore: mem, before: func() { mustEnq(t, other, "x") }}
	c, err := enq(t, newManifestEnqueuer(st, "m"), nil, "a", "b")
	if err != nil || c != 1 {
		t.Fatalf("c=%d err=%v", c, err)
	}
	checkManifest(t, mem, "seed", "x", "a", "b")
}

func TestEnqueueCleanFirstAttemptNoScan(t *testing.T) {
	mem := objstore.NewInMemory()
	mustEnq(t, newManifestEnqueuer(mem, "m"), "a")
	// The first read never dedups, even for a Location already present.
	var state enqueueState
	c, err := enq(t, newManifestEnqueuer(mem, "m"), &state, "a")
	if err != nil || c != 0 {
		t.Fatalf("c=%d err=%v", c, err)
	}
	if !state.seen || state.seqFloor != 1 {
		t.Fatalf("state = %+v", state)
	}
	checkManifest(t, mem, "a", "a")
}

// clockStore advances a fake clock by `delay` when a manifest PUT is applied,
// simulating a slow CAS.
type clockStore struct {
	objstore.ObjectStore
	clock *fakeClock
	delay time.Duration
}

func (s *clockStore) PutIfMatch(ctx context.Context, p string, d []byte, v *objstore.Version) error {
	err := s.ObjectStore.PutIfMatch(ctx, p, d, v)
	s.clock.advance(s.delay)
	return err
}

type fakeClock struct {
	mu  sync.Mutex
	cur time.Time
}

func (c *fakeClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cur
}

func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	c.cur = c.cur.Add(d)
	c.mu.Unlock()
}

func ackWith(t *testing.T, deadline, casDelay time.Duration) error {
	t.Helper()
	clk := &fakeClock{cur: time.Unix(1_700_000_000, 0)}
	store := &clockStore{ObjectStore: objstore.NewInMemory(), clock: clk, delay: casDelay}
	cfg := testConfig()
	cfg.FlushSizeBytes = 1
	cfg.AckDeadline = deadline
	cfg.now = clk.now
	p := NewProducer(store, cfg)
	defer func() { _ = p.Close(context.Background()) }()
	h, err := p.Append([][]byte{[]byte("entry")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return h.Watcher.AwaitDurable(ctx)
}

func TestAckDeadlineExceededFailsAck(t *testing.T) {
	if err := ackWith(t, time.Minute, 2*time.Minute); !errors.Is(err, ErrAckDeadlineExceeded) {
		t.Fatalf("err = %v, want ErrAckDeadlineExceeded", err)
	}
}

func TestAckDeadlineBeforeDeadlineAcks(t *testing.T) {
	if err := ackWith(t, time.Minute, time.Second); err != nil {
		t.Fatalf("err = %v, want nil", err)
	}
}

func TestAckDeadlineDisabledAcksLateCAS(t *testing.T) {
	if err := ackWith(t, 0, time.Hour); err != nil {
		t.Fatalf("err = %v, want nil", err)
	}
}
