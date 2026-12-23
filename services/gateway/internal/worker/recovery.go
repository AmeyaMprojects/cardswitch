package worker

import (
	"context"
	"errors"
	"log"
	"net/http"
	"time"

	"github.com/AmeyaMprojects/cardswitch/services/gateway/internal/charges"
)

type RecoveryStore interface {
	ClaimStuck(ctx context.Context, olderThan time.Duration, limit int) ([]charges.Charge, error)
	FinishReversal(ctx context.Context, c charges.Charge, httpStatus int, body []byte) error
	FreeAbandonedKeys(ctx context.Context, olderThan time.Duration) (int64, error)
}

// Recovery resolves requests that never finished: the gateway crashed, or it
// lost the switch's answer. It cannot know whether the issuer approved, so it
// reverses, which is correct either way, and stores a final decline so the
// merchant's retries stop getting 409.
type Recovery struct {
	Store    RecoveryStore
	Switch   Reverser
	After    time.Duration // how long a charge may stay unfinished
	Interval time.Duration
	Observe  func(err error) // optional, for metrics
}

func (r *Recovery) Run(ctx context.Context) {
	t := time.NewTicker(r.Interval)
	defer t.Stop()
	for {
		if err := r.sweep(ctx); err != nil && ctx.Err() == nil {
			log.Printf("recovery: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (r *Recovery) sweep(ctx context.Context) error {
	freed, err := r.Store.FreeAbandonedKeys(ctx, r.After)
	if freed > 0 {
		log.Printf("recovery: freed %d idempotency keys that never reached the switch", freed)
	}
	stuck, claimErr := r.Store.ClaimStuck(ctx, r.After, batchSize)
	err = errors.Join(err, claimErr)
	for _, c := range stuck {
		recErr := r.recover(ctx, c)
		if r.Observe != nil {
			r.Observe(recErr)
		}
		if recErr != nil {
			// The charge stays REVERSING and is claimed again later.
			log.Printf("recovery: charge %s not reversed yet: %v", c.ID, recErr)
			continue
		}
		log.Printf("recovery: charge %s reversed", c.ID)
	}
	return err
}

func (r *Recovery) recover(ctx context.Context, c charges.Charge) error {
	rctx, cancel := context.WithTimeout(ctx, deliverTimeout)
	defer cancel()
	if err := r.Switch.Reverse(rctx, c); err != nil {
		return err
	}
	c.Status, c.ResponseCode = charges.StatusReversed, charges.CodeIssuerUnavailable
	res := charges.ChargeResult(http.StatusPaymentRequired, c)
	return r.Store.FinishReversal(ctx, c, res.HTTPStatus, res.Body)
}
