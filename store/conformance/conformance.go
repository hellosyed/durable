// Package conformance checks that a store does what the engine relies on. Every
// store in this module passes it, and one written elsewhere should too.
package conformance

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/syedshariq-a/durable/store"
)

// Open returns a new, empty store that measures leases with the given clock and
// is closed when the test ends.
type Open func(t *testing.T, now func() time.Time) store.Store

// Run runs the suite.
func Run(t *testing.T, open Open) {
	for _, test := range []struct {
		name string
		run  func(*testing.T, *fixture)
	}{
		{"CreateRun", testCreateRun},
		{"ListRuns", testListRuns},
		{"ClaimAndLeaseExpiry", testClaimAndLeaseExpiry},
		{"ClaimOrder", testClaimOrder},
		{"ClaimFilter", testClaimFilter},
		{"EndedRunsAreNotClaimed", testEndedRunsAreNotClaimed},
		{"HandedBackRunIsClaimable", testHandedBackRun},
		{"ConcurrentClaims", testConcurrentClaims},
		{"StaleEpochCannotWrite", testStaleEpochCannotWrite},
		{"ClaimFencesAppends", testClaimFencesAppends},
		{"Journal", testJournal},
		{"LatestSnapshot", testLatestSnapshot},
		{"SeqTaken", testSeqTaken},
		{"ConcurrentAppends", testConcurrentAppends},
		{"Signals", testSignals},
		{"SuspendUntil", testSuspendUntil},
		{"SuspendForSignal", testSuspendForSignal},
		{"SignalAndSuspendTogether", testSignalAndSuspendTogether},
		{"Cancel", testCancel},
		{"Blobs", testBlobs},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			c := &clock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
			test.run(t, &fixture{Store: open(t, c.Now), clock: c})
		})
	}
}

type clock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *clock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

type fixture struct {
	store.Store
	clock *clock
}

func (f *fixture) create(t *testing.T, id string) {
	t.Helper()
	if err := f.CreateRun(t.Context(), store.Run{ID: id, Workflow: "wf", Input: []byte(`1`)}); err != nil {
		t.Fatal(err)
	}
}

func claimant(worker string) store.Claimant {
	return store.Claimant{Worker: worker, Workflows: []string{"wf"}}
}

// claim returns nil if there is nothing to claim.
func (f *fixture) claim(t *testing.T, c store.Claimant) *store.Run {
	t.Helper()
	r, err := f.Claim(t.Context(), c, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func (f *fixture) mustClaim(t *testing.T, worker string) *store.Run {
	t.Helper()
	r := f.claim(t, claimant(worker))
	if r == nil {
		t.Fatal("nothing to claim")
	}
	return r
}

func (f *fixture) get(t *testing.T, id string) *store.Run {
	t.Helper()
	r, err := f.GetRun(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func (f *fixture) load(t *testing.T, id string) []store.Entry {
	t.Helper()
	entries, err := f.Load(t.Context(), id, 0)
	if err != nil {
		t.Fatal(err)
	}
	return entries
}

func testCreateRun(t *testing.T, f *fixture) {
	if _, err := f.GetRun(t.Context(), "r1"); !errors.Is(err, store.ErrRunNotFound) {
		t.Errorf("missing run: got %v, want ErrRunNotFound", err)
	}
	for _, input := range []string{"first", "second"} {
		r := store.Run{ID: "r1", Workflow: "wf", Input: []byte(input), CodeVersion: "v1"}
		if err := f.CreateRun(t.Context(), r); err != nil {
			t.Fatal(err)
		}
	}
	r := f.get(t, "r1")
	if r.Workflow != "wf" || string(r.Input) != "first" || r.CodeVersion != "v1" || r.Status != store.StatusPending ||
		r.Epoch != 0 || !r.LeaseUntil.IsZero() || !r.CreatedAt.Equal(f.clock.Now()) {
		t.Errorf("got %+v", r)
	}
}

func testListRuns(t *testing.T, f *fixture) {
	for _, id := range []string{"a", "c", "b"} {
		f.create(t, id)
		f.clock.advance(time.Second)
	}
	r := f.mustClaim(t, "w")
	if err := f.Suspend(t.Context(), r.ID, r.Epoch, store.Wait{Signal: "go"}); err != nil {
		t.Fatal(err)
	}
	for limit, want := range map[int][]string{10: {"b", "c", "a"}, 2: {"b", "c"}} {
		runs, err := f.ListRuns(t.Context(), limit)
		if err != nil {
			t.Fatal(err)
		}
		got := make([]string, 0, len(runs))
		for _, r := range runs {
			got = append(got, r.ID)
			if r.Input != nil || r.Workflow != "wf" || (r.ID == "a") != (r.WaitSignal == "go") {
				t.Errorf("run: %+v", r)
			}
		}
		if !slices.Equal(got, want) {
			t.Errorf("limit %d: got %s, want %s", limit, got, want)
		}
	}
}

func testClaimAndLeaseExpiry(t *testing.T, f *fixture) {
	if r := f.claim(t, claimant("a")); r != nil {
		t.Fatalf("claimed %+v from an empty store", r)
	}
	f.create(t, "r1")
	r := f.mustClaim(t, "a")
	if err := f.Check(t.Context(), "r1", r.Epoch); err != nil {
		t.Errorf("check: %v", err)
	}
	if r.ID != "r1" || r.Epoch != 1 || r.Worker != "a" || r.Status != store.StatusRunning ||
		!r.LeaseUntil.Equal(f.clock.Now().Add(time.Minute)) {
		t.Errorf("claimed run: %+v", r)
	}
	f.clock.advance(time.Minute - time.Microsecond)
	if r := f.claim(t, claimant("b")); r != nil {
		t.Fatalf("claimed %+v while a's lease was good", r)
	}
	if err := f.Heartbeat(t.Context(), "r1", 1, time.Minute); err != nil {
		t.Fatal(err)
	}
	f.clock.advance(time.Minute - time.Microsecond)
	if r := f.claim(t, claimant("b")); r != nil {
		t.Fatalf("claimed %+v though a had renewed its lease", r)
	}
	f.clock.advance(time.Microsecond)
	if r := f.mustClaim(t, "b"); r.Epoch != 2 || r.Worker != "b" {
		t.Errorf("claimed run: %+v", r)
	}
}

func testClaimOrder(t *testing.T, f *fixture) {
	for _, id := range []string{"z", "y", "x"} {
		f.create(t, id)
		f.clock.advance(time.Second)
	}
	for _, want := range []string{"z", "y", "x"} {
		if r := f.mustClaim(t, "a"); r.ID != want {
			t.Errorf("claimed %s, want %s: the oldest goes first", r.ID, want)
		}
	}
}

func testClaimFilter(t *testing.T, f *fixture) {
	f.create(t, "r1") // Its creator's version is empty.
	for _, c := range []store.Claimant{
		{Worker: "no workflows"},
		{Worker: "another workflow", Workflows: []string{"wf2", "w"}},
	} {
		if r := f.claim(t, c); r != nil {
			t.Errorf("%s: claimed %+v", c.Worker, r)
		}
	}

	// Nobody has run any of it, so it can go to any version.
	wf := []string{"other", "wf"}
	r := f.claim(t, store.Claimant{Worker: "v1", Workflows: wf, Version: "v1"})
	if r == nil || r.CodeVersion != "v1" {
		t.Fatalf("claimed %+v, want r1 as v1", r)
	}
	if err := f.SetStatus(t.Context(), "r1", r.Epoch, store.StatusPending, nil, ""); err != nil {
		t.Fatal(err)
	}
	// Now it is v1's, also when it has been handed back.
	for _, c := range []store.Claimant{
		{Worker: "no version", Workflows: wf},
		{Worker: "v2", Workflows: wf, Version: "v2"},
		{Worker: "v3 after v2", Workflows: wf, Version: "v3", Accepts: []string{"v2"}},
	} {
		if r := f.claim(t, c); r != nil {
			t.Errorf("%s: claimed %+v", c.Worker, r)
		}
	}
	r = f.claim(t, store.Claimant{Worker: "v2 after v1", Workflows: wf, Version: "v2", Accepts: []string{"v0", "v1"}})
	if r == nil || r.CodeVersion != "v1" {
		t.Errorf("claimed %+v, want r1, still as v1", r)
	}
}

func testEndedRunsAreNotClaimed(t *testing.T, f *fixture) {
	for _, status := range []store.Status{store.StatusCompleted, store.StatusFailed} {
		f.create(t, string(status))
		r := f.mustClaim(t, "a")
		if err := f.SetStatus(t.Context(), r.ID, r.Epoch, status, []byte("out"), "message"); err != nil {
			t.Fatal(err)
		}
		if r = f.get(t, r.ID); r.Status != status || string(r.Output) != "out" || r.Error != "message" ||
			r.Worker != "" || !r.LeaseUntil.IsZero() {
			t.Errorf("run: %+v", r)
		}
		if err := f.Heartbeat(t.Context(), r.ID, r.Epoch, time.Minute); !errors.Is(err, store.ErrStaleEpoch) {
			t.Errorf("heartbeat for a run that is %s: %v, want ErrStaleEpoch", status, err)
		}
	}
	f.clock.advance(time.Hour)
	if r := f.claim(t, claimant("b")); r != nil {
		t.Errorf("claimed %+v", r)
	}
}

func testHandedBackRun(t *testing.T, f *fixture) {
	f.create(t, "r1")
	r := f.mustClaim(t, "a")
	if err := f.SetStatus(t.Context(), "r1", r.Epoch, store.StatusPending, nil, ""); err != nil {
		t.Fatal(err)
	}
	if r := f.mustClaim(t, "b"); r.Epoch != 2 {
		t.Errorf("claimed run: %+v", r)
	}
}

func testConcurrentClaims(t *testing.T, f *fixture) {
	const runs, workers = 40, 8
	for i := range runs {
		f.create(t, fmt.Sprintf("r%d", i))
	}
	var (
		mu  sync.Mutex
		got = map[string]int{}
		wg  sync.WaitGroup
	)
	for w := range workers {
		wg.Go(func() {
			// A claim may miss runs that others are just claiming, so wait for all
			// of them instead of stopping at the first nil.
			for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); {
				r, err := f.Claim(t.Context(), claimant(fmt.Sprintf("w%d", w)), time.Minute)
				if err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				if r != nil {
					got[r.ID]++
				}
				all := len(got) == runs
				mu.Unlock()
				if all {
					return
				}
			}
		})
	}
	wg.Wait()
	if len(got) != runs {
		t.Errorf("%d runs claimed, want %d", len(got), runs)
	}
	for id, n := range got {
		if n != 1 {
			t.Errorf("run %s claimed %d times", id, n)
		}
	}
}

func testStaleEpochCannotWrite(t *testing.T, f *fixture) {
	ctx := t.Context()
	f.create(t, "r1")
	old := f.mustClaim(t, "a")
	f.clock.advance(time.Hour)
	f.mustClaim(t, "b")
	before := f.get(t, "r1")

	for name, write := range map[string]func() error{
		"append": func() error {
			return f.Append(ctx, "r1", old.Epoch, store.Entry{Seq: 1, Kind: store.KindStep, Name: "x", CompletedAt: f.clock.Now()})
		},
		"check":      func() error { return f.Check(ctx, "r1", old.Epoch) },
		"suspend":    func() error { return f.Suspend(ctx, "r1", old.Epoch, store.Wait{Signal: "go"}) },
		"heartbeat":  func() error { return f.Heartbeat(ctx, "r1", old.Epoch, time.Hour) },
		"set status": func() error { return f.SetStatus(ctx, "r1", old.Epoch, store.StatusCompleted, nil, "") },
	} {
		if err := write(); !errors.Is(err, store.ErrStaleEpoch) {
			t.Errorf("%s: got %v, want ErrStaleEpoch", name, err)
		}
	}
	if entries := f.load(t, "r1"); len(entries) != 0 {
		t.Errorf("journal: %+v, want it empty", entries)
	}
	if after := f.get(t, "r1"); after.Worker != "b" || after.Status != store.StatusRunning || !after.LeaseUntil.Equal(before.LeaseUntil) {
		t.Errorf("run: %+v, want %+v", after, before)
	}
}

// Appends race with a claim. Whatever the claim's winner finds in the journal
// has to stay as it is: an append of the old epoch may land before the claim or
// not at all.
func testClaimFencesAppends(t *testing.T, f *fixture) {
	ctx := t.Context()
	const rounds, writers = 40, 4
	for round := range rounds {
		id := fmt.Sprintf("r%d", round)
		f.create(t, id)
		old := f.mustClaim(t, "a")
		f.clock.advance(time.Hour) // a's lease has run out, but it does not know.

		var wg sync.WaitGroup
		start := make(chan struct{})
		for w := range writers {
			wg.Go(func() {
				<-start
				for n := range 5 {
					err := f.Append(ctx, id, old.Epoch, store.Entry{
						Seq: int64(1 + w + n*writers), Kind: store.KindStep, Name: "x", CompletedAt: f.clock.Now(),
					})
					if errors.Is(err, store.ErrStaleEpoch) {
						return
					}
					if err != nil {
						t.Error(err)
					}
				}
			})
		}
		close(start)
		var claimed *store.Run
		for claimed == nil && !t.Failed() { // An append in progress can hold it back.
			claimed = f.claim(t, claimant("b"))
		}
		found := len(f.load(t, id))
		wg.Wait()
		if now := len(f.load(t, id)); now != found {
			t.Fatalf("round %d: the journal had %d entries when the run was claimed, and later %d", round, found, now)
		}
		if err := f.SetStatus(ctx, id, claimed.Epoch, store.StatusCompleted, nil, ""); err != nil {
			t.Fatal(err)
		}
	}
}

func testJournal(t *testing.T, f *fixture) {
	f.create(t, "r1")
	f.create(t, "r2")
	epoch := f.mustClaim(t, "a").Epoch
	at := time.Date(2026, 1, 2, 3, 4, 5, 678901000, time.UTC)
	want := []store.Entry{
		{Seq: 1, Kind: store.KindNow, Name: "now", Output: []byte("\x00\xff{}")},
		{Seq: 2, Kind: store.KindStep, Name: "é \x1b", InputHash: []byte{1}, Error: "failed\n"},
		{Seq: 10, Kind: store.KindSnapshot, Name: "s", BlobHash: []byte{2}},
	}
	// Steps can finish in any order, but the journal is in the order of the seqs.
	for _, i := range []int{2, 0, 1} {
		want[i].CompletedAt = at
		if err := f.Append(t.Context(), "r1", epoch, want[i]); err != nil {
			t.Fatal(err)
		}
	}
	got := f.load(t, "r1")
	if len(got) != len(want) {
		t.Fatalf("got %d entries, want %d", len(got), len(want))
	}
	for i, w := range want {
		g := got[i]
		if g.Seq != w.Seq || g.Kind != w.Kind || g.Name != w.Name || g.Error != w.Error || g.Epoch != epoch ||
			!g.CompletedAt.Equal(at) || !bytes.Equal(g.InputHash, w.InputHash) ||
			!bytes.Equal(g.Output, w.Output) || !bytes.Equal(g.BlobHash, w.BlobHash) {
			t.Errorf("got  %+v\nwant %+v", g, w)
		}
	}
	if later, err := f.Load(t.Context(), "r1", 2); err != nil || len(later) != 1 || later[0].Seq != 10 {
		t.Errorf("after seq 2: %+v, %v", later, err)
	}
	if other := f.load(t, "r2"); len(other) != 0 {
		t.Errorf("another run's journal: %+v", other)
	}
}

func testLatestSnapshot(t *testing.T, f *fixture) {
	f.create(t, "r1")
	f.create(t, "r2")
	epoch := f.mustClaim(t, "a").Epoch
	for seq, kind := range []store.Kind{store.KindStep, store.KindSnapshot, store.KindStep, store.KindSnapshot, store.KindStep} {
		want := int64(seq / 2 * 2) // The seqs begin at 1, so 2 and 4 are snapshots.
		got, err := f.LatestSnapshot(t.Context(), "r1")
		if err != nil || (got == nil) != (want == 0) || (got != nil && (got.Seq != want || got.Kind != store.KindSnapshot)) {
			t.Errorf("after %d entries: got %+v, %v; want seq %d", seq, got, err, want)
		}
		entry := store.Entry{Seq: int64(seq + 1), Kind: kind, Name: "x", Output: []byte("1"), CompletedAt: f.clock.Now()}
		if err := f.Append(t.Context(), "r1", epoch, entry); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := f.LatestSnapshot(t.Context(), "r2"); got != nil || err != nil {
		t.Errorf("another run: got %+v, %v", got, err)
	}
}

func testSeqTaken(t *testing.T, f *fixture) {
	f.create(t, "r1")
	epoch := f.mustClaim(t, "a").Epoch
	first := store.Entry{Seq: 1, Kind: store.KindStep, Name: "first", CompletedAt: f.clock.Now()}
	if err := f.Append(t.Context(), "r1", epoch, first); err != nil {
		t.Fatal(err)
	}
	second := first
	second.Name = "second"
	if err := f.Append(t.Context(), "r1", epoch, second); !errors.Is(err, store.ErrSeqTaken) {
		t.Errorf("got %v, want ErrSeqTaken", err)
	}
	if got := f.load(t, "r1"); len(got) != 1 || got[0].Name != "first" {
		t.Errorf("journal: %+v", got)
	}
}

func testConcurrentAppends(t *testing.T, f *fixture) {
	f.create(t, "r1")
	epoch := f.mustClaim(t, "a").Epoch
	const entries = 50
	var wg sync.WaitGroup
	for i := range entries {
		wg.Go(func() {
			err := f.Append(t.Context(), "r1", epoch, store.Entry{
				Seq: int64(i + 1), Kind: store.KindStep, Name: "x", CompletedAt: f.clock.Now(),
			})
			if err != nil {
				t.Error(err)
			}
		})
	}
	for range 5 { // The lease is renewed in the meantime.
		if err := f.Heartbeat(t.Context(), "r1", epoch, time.Minute); err != nil {
			t.Error(err)
		}
	}
	wg.Wait()
	if got := f.load(t, "r1"); len(got) != entries {
		t.Errorf("%d entries, want %d", len(got), entries)
	}
}

func testSignals(t *testing.T, f *fixture) {
	if err := f.PutSignal(t.Context(), "nope", "go", nil); !errors.Is(err, store.ErrRunNotFound) {
		t.Errorf("signal to a missing run: got %v, want ErrRunNotFound", err)
	}
	f.create(t, "r1")
	f.create(t, "r2")
	if _, ok, err := f.GetSignal(t.Context(), "r1", "go"); ok || err != nil {
		t.Errorf("before the signal: %v, %v", ok, err)
	}
	for _, send := range []struct {
		payload string
		want    error
	}{{"first", nil}, {"first", nil}, {"second", store.ErrSignalTaken}} {
		if err := f.PutSignal(t.Context(), "r1", "go", []byte(send.payload)); !errors.Is(err, send.want) {
			t.Errorf("signal %s: got %v, want %v", send.payload, err, send.want)
		}
	}
	if payload, ok, err := f.GetSignal(t.Context(), "r1", "go"); string(payload) != "first" || !ok || err != nil {
		t.Errorf("got %q, %v, %v", payload, ok, err)
	}
	if _, ok, err := f.GetSignal(t.Context(), "r2", "go"); ok || err != nil {
		t.Errorf("another run has it too: %v, %v", ok, err)
	}
}

func (f *fixture) suspend(t *testing.T, r *store.Run, w store.Wait) {
	t.Helper()
	if err := f.Suspend(t.Context(), r.ID, r.Epoch, w); err != nil {
		t.Fatal(err)
	}
}

func testSuspendUntil(t *testing.T, f *fixture) {
	f.create(t, "r1")
	wake := f.clock.Now().Add(time.Hour)
	f.suspend(t, f.mustClaim(t, "a"), store.Wait{Until: wake})
	if r := f.get(t, "r1"); r.Status != store.StatusWaiting || !r.WakeAt.Equal(wake) || r.Worker != "" || !r.LeaseUntil.IsZero() {
		t.Errorf("suspended run: %+v", r)
	}
	f.clock.advance(time.Hour - time.Microsecond)
	if r := f.claim(t, claimant("b")); r != nil {
		t.Fatalf("claimed %+v too early", r)
	}
	f.clock.advance(time.Microsecond)
	r := f.mustClaim(t, "b")
	if r.Epoch != 2 || r.Status != store.StatusRunning || !r.WakeAt.Equal(wake) {
		t.Errorf("claimed run: %+v", r)
	}

	// The timer is gone once the run waits for something else.
	f.suspend(t, r, store.Wait{Signal: "go"})
	if r := f.claim(t, claimant("b")); r != nil {
		t.Errorf("claimed %+v, which waits for a signal", r)
	}
}

func testSuspendForSignal(t *testing.T, f *fixture) {
	f.create(t, "r1")
	f.create(t, "r2")
	first, second := f.mustClaim(t, "a"), f.mustClaim(t, "a")
	f.suspend(t, first, store.Wait{Signal: "go"})
	f.suspend(t, second, store.Wait{Signal: "go"})
	if r := f.get(t, "r1"); r.Status != store.StatusWaiting || r.WaitSignal != "go" || !r.WakeAt.IsZero() {
		t.Errorf("suspended run: %+v", r)
	}
	if err := f.PutSignal(t.Context(), "r2", "other", nil); err != nil {
		t.Fatal(err)
	}
	f.clock.advance(time.Hour)
	if r := f.claim(t, claimant("b")); r != nil {
		t.Fatalf("claimed %+v without its signal", r)
	}
	if err := f.PutSignal(t.Context(), "r2", "go", nil); err != nil {
		t.Fatal(err)
	}
	r := f.mustClaim(t, "b")
	if r.ID != "r2" || r.WaitSignal != "" {
		t.Errorf("claimed run: %+v, want r2", r)
	}
	// A signal that came first does not get lost.
	f.suspend(t, r, store.Wait{Signal: "other"})
	if r := f.mustClaim(t, "b"); r.ID != "r2" {
		t.Errorf("claimed run: %+v, want r2", r)
	}
}

// A signal that arrives while the run is being suspended must wake it.
func testSignalAndSuspendTogether(t *testing.T, f *fixture) {
	for round := range 40 {
		id := fmt.Sprintf("r%d", round)
		f.create(t, id)
		r := f.mustClaim(t, "a")
		var wg sync.WaitGroup
		wg.Go(func() {
			if err := f.PutSignal(t.Context(), id, "go", nil); err != nil {
				t.Error(err)
			}
		})
		if err := f.Suspend(t.Context(), id, r.Epoch, store.Wait{Signal: "go"}); err != nil {
			t.Error(err)
		}
		wg.Wait()
		r = f.mustClaim(t, "b")
		if err := f.SetStatus(t.Context(), id, r.Epoch, store.StatusCompleted, nil, ""); err != nil {
			t.Fatal(err)
		}
	}
}

func testCancel(t *testing.T, f *fixture) {
	ctx := t.Context()
	if err := f.CancelRun(ctx, "nope"); !errors.Is(err, store.ErrRunNotFound) {
		t.Errorf("missing run: got %v, want ErrRunNotFound", err)
	}
	for _, id := range []string{"running", "waiting", "completed", "pending"} {
		f.create(t, id)
		f.clock.advance(time.Second)
	}
	running, waiting, completed := f.mustClaim(t, "a"), f.mustClaim(t, "a"), f.mustClaim(t, "a")
	f.suspend(t, waiting, store.Wait{Until: f.clock.Now()})
	if err := f.SetStatus(ctx, completed.ID, completed.Epoch, store.StatusCompleted, []byte("out"), ""); err != nil {
		t.Fatal(err)
	}
	for id, want := range map[string]error{"pending": nil, "running": nil, "waiting": nil, "completed": store.ErrRunEnded} {
		for range 2 { // Cancelling twice is fine.
			if err := f.CancelRun(ctx, id); !errors.Is(err, want) {
				t.Errorf("cancel a %s run: got %v, want %v", id, err, want)
			}
		}
	}
	if r := f.get(t, "completed"); r.Status != store.StatusCompleted || string(r.Output) != "out" {
		t.Errorf("completed run: %+v", r)
	}
	if r := f.get(t, "running"); r.Status != store.StatusCancelled || r.Worker != "" || !r.LeaseUntil.IsZero() {
		t.Errorf("cancelled run: %+v", r)
	}
	f.clock.advance(time.Hour)
	if r := f.claim(t, claimant("b")); r != nil {
		t.Errorf("claimed %+v", r)
	}

	// The worker that had it finds out, and can't bring it back.
	for name, call := range map[string]func() error{
		"check":     func() error { return f.Check(ctx, "running", running.Epoch) },
		"heartbeat": func() error { return f.Heartbeat(ctx, "running", running.Epoch, time.Hour) },
		"complete": func() error {
			return f.SetStatus(ctx, "running", running.Epoch, store.StatusCompleted, nil, "")
		},
		"suspend": func() error { return f.Suspend(ctx, "running", running.Epoch, store.Wait{Signal: "go"}) },
	} {
		if err := call(); !errors.Is(err, store.ErrCancelled) {
			t.Errorf("%s: got %v, want ErrCancelled", name, err)
		}
	}
	// But what its last step did is still recorded.
	entry := store.Entry{Seq: 1, Kind: store.KindStep, Name: "x", CompletedAt: f.clock.Now()}
	if err := f.Append(ctx, "running", running.Epoch, entry); err != nil {
		t.Errorf("append: %v", err)
	}
}

func testBlobs(t *testing.T, f *fixture) {
	for _, data := range [][]byte{nil, bytes.Repeat([]byte("x\x00"), 1<<19)} {
		for range 2 { // Saving the same data again is fine.
			hash, err := f.PutBlob(t.Context(), data)
			if err != nil {
				t.Fatal(err)
			}
			if got, err := f.GetBlob(t.Context(), hash); err != nil || !bytes.Equal(got, data) {
				t.Errorf("got %d bytes, %v; want %d", len(got), err, len(data))
			}
		}
	}
	if _, err := f.GetBlob(context.Background(), []byte("missing")); err == nil {
		t.Error("no error for a missing blob")
	}
}
