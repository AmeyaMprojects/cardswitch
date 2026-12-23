package store

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/AmeyaMprojects/cardswitch/services/gateway/internal/charges"
	"github.com/AmeyaMprojects/cardswitch/services/gateway/internal/worker"
)

// ClaimOutbox leases up to limit due items. SKIP LOCKED lets several gateways
// claim different rows; a gateway that dies mid-delivery loses its lease and
// the item is picked up again.
func (p *Postgres) ClaimOutbox(ctx context.Context, limit int, lease time.Duration) ([]worker.Item, error) {
	rows, err := p.pool.Query(ctx,
		`WITH due AS (
		     SELECT id FROM outbox
		     WHERE delivered_at IS NULL AND next_attempt_at <= now()
		     ORDER BY next_attempt_at LIMIT $1
		     FOR UPDATE SKIP LOCKED
		 ), claimed AS (
		     UPDATE outbox o SET attempts = attempts + 1, next_attempt_at = now() + $2::interval
		     FROM due WHERE o.id = due.id
		     RETURNING o.id, o.kind, o.attempts, o.charge_id
		 )
		 SELECT claimed.id, claimed.kind, claimed.attempts, `+chargeColumns+`
		 FROM claimed JOIN charges c ON c.charge_id = claimed.charge_id`, limit, lease)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (worker.Item, error) {
		var it worker.Item
		err := row.Scan(append([]any{&it.ID, &it.Kind, &it.Attempts}, chargeFields(&it.Charge)...)...)
		return it, err
	})
}

func (p *Postgres) MarkDelivered(ctx context.Context, id int64) error {
	_, err := p.pool.Exec(ctx, `UPDATE outbox SET delivered_at = now(), last_error = NULL WHERE id = $1`, id)
	return err
}

func (p *Postgres) MarkFailed(ctx context.Context, id int64, retryIn time.Duration, reason string) error {
	_, err := p.pool.Exec(ctx,
		`UPDATE outbox SET next_attempt_at = now() + $2::interval, last_error = $3
		 WHERE id = $1 AND delivered_at IS NULL`, id, retryIn, reason)
	return err
}

// OutboxBacklog reports how many items are undelivered and the oldest one's age.
func (p *Postgres) OutboxBacklog(ctx context.Context) (n int64, oldest time.Duration, err error) {
	var secs float64
	err = p.pool.QueryRow(ctx,
		`SELECT count(*), COALESCE(EXTRACT(EPOCH FROM now() - min(created_at)), 0)::float8
		 FROM outbox WHERE delivered_at IS NULL`).Scan(&n, &secs)
	return n, time.Duration(secs * float64(time.Second)), err
}

// ClaimStuck moves charges unfinished for longer than olderThan to REVERSING
// and returns them. After that a slow request can no longer approve them:
// FinishCharge only accepts PENDING. Charges left in REVERSING are returned
// again once their last claim is older than olderThan.
func (p *Postgres) ClaimStuck(ctx context.Context, olderThan time.Duration, limit int) ([]charges.Charge, error) {
	rows, err := p.pool.Query(ctx,
		`WITH stuck AS (
		     SELECT charge_id FROM charges
		     WHERE status IN ('PENDING', 'REVERSING') AND updated_at < now() - $1::interval
		     ORDER BY created_at LIMIT $2
		     FOR UPDATE SKIP LOCKED
		 )
		 UPDATE charges c SET status = 'REVERSING', updated_at = now()
		 FROM stuck WHERE c.charge_id = stuck.charge_id
		 RETURNING `+chargeColumns, olderThan, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (charges.Charge, error) {
		var c charges.Charge
		err := row.Scan(chargeFields(&c)...)
		return c, err
	})
}

// FinishReversal records that recovery reversed a charge claimed by ClaimStuck.
func (p *Postgres) FinishReversal(ctx context.Context, c charges.Charge, httpStatus int, body []byte) error {
	return p.finish(ctx, c, "REVERSING", httpStatus, body, charges.NoWork)
}

// FreeAbandonedKeys deletes unfinished idempotency records that never got as
// far as a charge. Nothing was sent to the switch, so the client may retry.
func (p *Postgres) FreeAbandonedKeys(ctx context.Context, olderThan time.Duration) (int64, error) {
	tag, err := p.pool.Exec(ctx,
		`DELETE FROM idempotency_keys k
		 WHERE k.response_status IS NULL AND k.created_at < now() - $1::interval
		   AND NOT EXISTS (SELECT 1 FROM charges c WHERE c.merchant_id = k.merchant_id AND c.idem_key = k.idem_key)`, olderThan)
	return tag.RowsAffected(), err
}
