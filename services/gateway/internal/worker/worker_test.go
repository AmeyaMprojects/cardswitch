package worker

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/AmeyaMprojects/cardswitch/services/gateway/internal/charges"
)

var errDown = errors.New("down")

type fake struct {
	mu        sync.Mutex
	items     []Item
	log       []string
	retryIn   time.Duration
	ledgerErr error
	switchErr error

	stuck    []charges.Charge
	finished []charges.Charge
	body     []byte
}

func (f *fake) add(s string) { f.mu.Lock(); f.log = append(f.log, s); f.mu.Unlock() }

func (f *fake) ClaimOutbox(context.Context, int, time.Duration) ([]Item, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	items := f.items
	f.items = nil
	return items, nil
}
func (f *fake) MarkDelivered(context.Context, int64) error { f.add("delivered"); return nil }
func (f *fake) MarkFailed(_ context.Context, _ int64, in time.Duration, _ string) error {
	f.retryIn = in
	f.add("failed")
	return nil
}
func (f *fake) PostHold(context.Context, charges.Charge) error { f.add("hold"); return f.ledgerErr }
func (f *fake) Approved(context.Context, charges.Charge) error { f.add("event"); return nil }
func (f *fake) Reverse(context.Context, charges.Charge) error  { f.add("reverse"); return f.switchErr }

func (f *fake) ClaimStuck(context.Context, time.Duration, int) ([]charges.Charge, error) {
	return f.stuck, nil
}
func (f *fake) FinishReversal(_ context.Context, c charges.Charge, _ int, body []byte) error {
	f.finished, f.body = append(f.finished, c), body
	return nil
}
func (f *fake) FreeAbandonedKeys(context.Context, time.Duration) (int64, error) { return 0, nil }

func TestDeliver(t *testing.T) {
	cases := []struct {
		name string
		kind charges.OutboxKind
		f    *fake
		want []string
	}{
		{"hold is posted before the event", charges.WorkApproved, &fake{}, []string{"hold", "event", "delivered"}},
		{"no event without a hold", charges.WorkApproved, &fake{ledgerErr: errDown}, []string{"hold", "failed"}},
		{"reversal", charges.WorkReversal, &fake{}, []string{"reverse", "delivered"}},
		{"unacknowledged reversal is retried", charges.WorkReversal, &fake{switchErr: errDown}, []string{"reverse", "failed"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			c.f.items = []Item{{ID: 1, Kind: c.kind, Attempts: 3}}
			if _, err := NewOutbox(c.f, c.f, c.f, c.f).deliverBatch(context.Background()); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(c.f.log, c.want) {
				t.Fatalf("log = %v, want %v", c.f.log, c.want)
			}
			if slices.Contains(c.want, "failed") && c.f.retryIn != 4*time.Second {
				t.Fatalf("retry in %s after 3 attempts, want 4s", c.f.retryIn)
			}
		})
	}
}

func TestBackoffIsCapped(t *testing.T) {
	for _, n := range []int{7, 64, 1_000_000} {
		if got := backoff(n); got != maxBackoff {
			t.Fatalf("backoff(%d) = %s, want %s", n, got, maxBackoff)
		}
	}
}

func TestNotifyWakesRun(t *testing.T) {
	f := &fake{}
	o := NewOutbox(f, f, f, f)
	o.Interval = time.Hour
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { o.Run(ctx); close(done) }()
	time.Sleep(20 * time.Millisecond) // let the first, empty poll pass

	f.mu.Lock()
	f.items = []Item{{ID: 1, Kind: charges.WorkReversal, Attempts: 1}}
	f.mu.Unlock()
	o.Notify()
	deadline := time.Now().Add(2 * time.Second)
	for {
		f.mu.Lock()
		n := len(f.log)
		f.mu.Unlock()
		if n == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("Notify did not trigger a delivery")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	<-done
}

func TestRecovery(t *testing.T) {
	f := &fake{stuck: []charges.Charge{{ID: "c1", Status: "REVERSING"}}}
	r := &Recovery{Store: f, Switch: f}
	if err := r.sweep(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(f.finished) != 1 || f.finished[0].Status != charges.StatusReversed {
		t.Fatalf("finished = %+v, want c1 REVERSED", f.finished)
	}
	var body charges.Response
	if json.Unmarshal(f.body, &body); body.Status != charges.StatusReversed || body.ResponseCode != "91" {
		t.Fatalf("stored response = %s", f.body)
	}

	f = &fake{stuck: f.stuck, switchErr: errDown}
	(&Recovery{Store: f, Switch: f}).sweep(context.Background())
	if len(f.finished) != 0 {
		t.Fatal("a charge the issuer did not acknowledge must stay unfinished")
	}
}
