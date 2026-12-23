package store

import (
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/AmeyaMprojects/cardswitch/services/gateway/internal/charges"
)

// These tests need a database with the schema in infra/postgres loaded.
// `make test-integration` provides one.
func open(t *testing.T) *Postgres {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL is not set")
	}
	p, err := NewPostgres(context.Background(), url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	if _, err := p.pool.Exec(context.Background(),
		`TRUNCATE outbox, charges, idempotency_keys, vault_tokens CASCADE;
		 INSERT INTO vault_tokens (token, pan_hmac, pan_cipher, bin, last4) VALUES ('tok', 'x', 'x', '411111', '1111')`); err != nil {
		t.Fatal(err)
	}
	return p
}

var ctx = context.Background()

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func pending(t *testing.T, p *Postgres, key string) charges.Charge {
	t.Helper()
	_, created, err := p.BeginIdempotent(ctx, "m_1", key, []byte("h"))
	must(t, err)
	if !created {
		t.Fatalf("key %s already exists", key)
	}
	c := charges.Charge{ID: uuid.NewString(), MerchantID: "m_1", IdemKey: key, Token: "tok", BIN: "411111", Last4: "1111",
		AmountMinor: 1999, Currency: "USD", Status: charges.StatusPending}
	must(t, p.CreateCharge(ctx, c))
	return c
}

func approve(c charges.Charge) charges.Charge {
	c.Status, c.IssuerID, c.ResponseCode, c.AuthCode = charges.StatusApproved, "issuer-a", "00", "123456"
	return c
}

func age(t *testing.T, p *Postgres) {
	t.Helper()
	_, err := p.pool.Exec(ctx, `UPDATE charges SET updated_at = now() - interval '1 hour'`)
	must(t, err)
	_, err = p.pool.Exec(ctx, `UPDATE idempotency_keys SET created_at = now() - interval '1 hour'`)
	must(t, err)
}

func TestConcurrentBeginHasOneWinner(t *testing.T) {
	p := open(t)
	var wins atomic.Int32
	var wg sync.WaitGroup
	for range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, created, err := p.BeginIdempotent(ctx, "m_1", "k", []byte("h")); err != nil {
				t.Error(err)
			} else if created {
				wins.Add(1)
			}
		}()
	}
	wg.Wait()
	if wins.Load() != 1 {
		t.Fatalf("%d winners, want 1", wins.Load())
	}
}

func TestFinishChargeCommitsEverythingTogether(t *testing.T) {
	p := open(t)
	c := approve(pending(t, p, "k"))
	must(t, p.FinishCharge(ctx, c, 200, []byte("body"), charges.WorkApproved))

	rec, _, err := p.GetIdempotent(ctx, "m_1", "k")
	must(t, err)
	if rec.Status != 200 || string(rec.Body) != "body" {
		t.Fatalf("record = %+v", rec)
	}
	items, err := p.ClaimOutbox(ctx, 10, time.Minute)
	must(t, err)
	if len(items) != 1 || items[0].Charge.ID != c.ID || items[0].Charge.IssuerID != "issuer-a" || items[0].Attempts != 1 {
		t.Fatalf("outbox = %+v", items)
	}
	if err := p.FinishCharge(ctx, c, 200, nil, charges.WorkApproved); !errors.Is(err, charges.ErrNotPending) {
		t.Fatalf("second finish: err = %v, want ErrNotPending", err)
	}
	got, found, err := p.GetCharge(ctx, "m_1", c.ID)
	must(t, err)
	if !found || got.Status != charges.StatusApproved || got.AuthCode != "123456" {
		t.Fatalf("charge = %+v", got)
	}
	if _, found, _ := p.GetCharge(ctx, "m_2", c.ID); found {
		t.Fatal("another merchant can read the charge")
	}
}

func TestFinishChargeRollsBackAsAWhole(t *testing.T) {
	p := open(t)
	c := pending(t, p, "k")
	if err := p.FinishCharge(ctx, approve(c), 200, nil, "NOT_A_KIND"); err == nil {
		t.Fatal("want the outbox constraint to reject the kind")
	}
	if got, _, _ := p.GetCharge(ctx, "m_1", c.ID); got.Status != charges.StatusPending {
		t.Fatalf("status = %s, want PENDING: approval without outbox work must not survive", got.Status)
	}
}

func TestOutboxLeaseAndRetry(t *testing.T) {
	p := open(t)
	must(t, p.FinishCharge(ctx, approve(pending(t, p, "k")), 200, nil, charges.WorkApproved))
	claim := func(lease time.Duration) int {
		items, err := p.ClaimOutbox(ctx, 10, lease)
		must(t, err)
		return len(items)
	}
	if claim(0) != 1 || claim(time.Minute) != 1 {
		t.Fatal("an expired lease must be claimable again")
	}
	if claim(time.Minute) != 0 {
		t.Fatal("a leased item must not be claimed twice")
	}
	var id int64
	must(t, p.pool.QueryRow(ctx, `SELECT id FROM outbox`).Scan(&id))
	must(t, p.MarkFailed(ctx, id, 0, "boom"))
	if n, _, err := p.OutboxBacklog(ctx); err != nil || n != 1 {
		t.Fatalf("backlog = %d, %v", n, err)
	}
	if claim(0) != 1 {
		t.Fatal("a failed item must be retried")
	}
	must(t, p.MarkDelivered(ctx, id))
	if claim(0) != 0 {
		t.Fatal("a delivered item must stay delivered")
	}
}

func TestRecoveryBeatsSlowApproval(t *testing.T) {
	p := open(t)
	c := pending(t, p, "k")
	if stuck, err := p.ClaimStuck(ctx, time.Minute, 10); err != nil || len(stuck) != 0 {
		t.Fatalf("claimed %d fresh charges, %v", len(stuck), err)
	}
	age(t, p)
	stuck, err := p.ClaimStuck(ctx, time.Minute, 10)
	must(t, err)
	if len(stuck) != 1 || stuck[0].BIN != "411111" {
		t.Fatalf("stuck = %+v", stuck)
	}
	if err := p.FinishCharge(ctx, approve(c), 200, nil, charges.WorkApproved); !errors.Is(err, charges.ErrNotPending) {
		t.Fatalf("err = %v; a charge being reversed must not become approved", err)
	}
	rev := stuck[0]
	rev.Status, rev.ResponseCode = charges.StatusReversed, "91"
	must(t, p.FinishReversal(ctx, rev, 402, []byte("reversed")))
	if rec, _, _ := p.GetIdempotent(ctx, "m_1", "k"); rec.Status != 402 {
		t.Fatalf("record = %+v, want the stored decline", rec)
	}
}

func TestAbandonedKeys(t *testing.T) {
	p := open(t)
	pending(t, p, "has-charge")
	_, _, err := p.BeginIdempotent(ctx, "m_1", "abandoned", []byte("h"))
	must(t, err)
	age(t, p)
	_, _, err = p.BeginIdempotent(ctx, "m_1", "fresh", []byte("h"))
	must(t, err)
	if n, err := p.FreeAbandonedKeys(ctx, time.Minute); err != nil || n != 1 {
		t.Fatalf("freed %d, %v; want only the old key without a charge", n, err)
	}
	late := charges.Charge{ID: uuid.NewString(), MerchantID: "m_1", IdemKey: "abandoned", Token: "tok", AmountMinor: 1, Currency: "USD", Status: charges.StatusPending}
	if err := p.CreateCharge(ctx, late); err == nil {
		t.Fatal("a request whose key was freed must not create a charge")
	}
}
