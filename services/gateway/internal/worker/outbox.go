// Package worker runs the gateway's background jobs: delivering outbox work
// and recovering charges a crash left unfinished.
package worker

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/AmeyaMprojects/cardswitch/services/gateway/internal/charges"
)

// Item is one claimed outbox row with the charge it belongs to.
type Item struct {
	ID       int64
	Kind     charges.OutboxKind
	Attempts int // including this one
	Charge   charges.Charge
}

type OutboxStore interface {
	ClaimOutbox(ctx context.Context, limit int, lease time.Duration) ([]Item, error)
	MarkDelivered(ctx context.Context, id int64) error
	MarkFailed(ctx context.Context, id int64, retryIn time.Duration, reason string) error
}

type Ledger interface {
	PostHold(ctx context.Context, c charges.Charge) error
}

type Events interface {
	Approved(ctx context.Context, c charges.Charge) error
}

type Reverser interface {
	Reverse(ctx context.Context, c charges.Charge) error
}

const (
	batchSize      = 32
	deliverTimeout = 10 * time.Second
	lease          = 30 * time.Second // must outlast deliverTimeout
	maxBackoff     = time.Minute
)

// Outbox delivers queued work at least once. Every receiver is idempotent:
// the ledger and the issuer dedupe by charge, and settlement by charge line.
type Outbox struct {
	Store    OutboxStore
	Ledger   Ledger
	Events   Events
	Switch   Reverser
	Observe  func(kind charges.OutboxKind, err error) // optional, for metrics
	Interval time.Duration

	wake chan struct{}
}

func NewOutbox(s OutboxStore, l Ledger, e Events, sw Reverser) *Outbox {
	return &Outbox{Store: s, Ledger: l, Events: e, Switch: sw, Interval: time.Second, wake: make(chan struct{}, 1)}
}

// Notify makes Run look for work now. It never blocks.
func (o *Outbox) Notify() {
	select {
	case o.wake <- struct{}{}:
	default: // a wake-up is already waiting
	}
}

// Run delivers work until ctx ends, then lets the current batch finish.
func (o *Outbox) Run(ctx context.Context) {
	t := time.NewTicker(o.Interval)
	defer t.Stop()
	for ctx.Err() == nil {
		n, err := o.deliverBatch(context.WithoutCancel(ctx))
		if err != nil {
			log.Printf("outbox: %v", err)
		}
		if n == batchSize {
			continue // probably more waiting
		}
		select {
		case <-ctx.Done():
		case <-t.C:
		case <-o.wake:
		}
	}
}

func (o *Outbox) deliverBatch(ctx context.Context) (int, error) {
	items, err := o.Store.ClaimOutbox(ctx, batchSize, lease)
	if err != nil {
		return 0, fmt.Errorf("claim: %w", err)
	}
	var wg sync.WaitGroup
	for _, it := range items {
		wg.Add(1)
		go func() {
			defer wg.Done()
			o.deliverOne(ctx, it)
		}()
	}
	wg.Wait()
	return len(items), nil
}

func (o *Outbox) deliverOne(ctx context.Context, it Item) {
	dctx, cancel := context.WithTimeout(ctx, deliverTimeout)
	err := o.deliver(dctx, it)
	cancel()
	if o.Observe != nil {
		o.Observe(it.Kind, err)
	}
	if err != nil {
		wait := backoff(it.Attempts)
		log.Printf("outbox: %s for charge %s failed (attempt %d, next in %s): %v", it.Kind, it.Charge.ID, it.Attempts, wait, err)
		err = o.Store.MarkFailed(ctx, it.ID, wait, err.Error())
	} else {
		err = o.Store.MarkDelivered(ctx, it.ID)
	}
	if err != nil {
		// The lease expires and the item is delivered again, which is safe.
		log.Printf("outbox: item %d: %v", it.ID, err)
	}
}

func (o *Outbox) deliver(ctx context.Context, it Item) error {
	switch it.Kind {
	case charges.WorkApproved:
		// Ledger first: once settlement sees the event, the hold it
		// reconciles against is already there.
		if err := o.Ledger.PostHold(ctx, it.Charge); err != nil {
			return fmt.Errorf("ledger hold: %w", err)
		}
		if err := o.Events.Approved(ctx, it.Charge); err != nil {
			return fmt.Errorf("publish auth.approved: %w", err)
		}
		return nil
	case charges.WorkReversal:
		return o.Switch.Reverse(ctx, it.Charge)
	}
	return fmt.Errorf("unknown outbox kind %q", it.Kind)
}

// backoff doubles from one second up to maxBackoff.
func backoff(attempts int) time.Duration {
	if attempts > 6 {
		return maxBackoff
	}
	return min(time.Second<<max(attempts-1, 0), maxBackoff)
}
