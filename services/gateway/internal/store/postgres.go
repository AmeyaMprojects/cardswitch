// Package store persists idempotency records and charges in Postgres.
package store

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/AmeyaMprojects/cardswitch/services/gateway/internal/charges"
)

type Postgres struct {
	pool *pgxpool.Pool
}

func NewPostgres(ctx context.Context, url string) (*Postgres, error) {
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, err
	}
	return &Postgres{pool: pool}, nil
}

func (p *Postgres) Close() { p.pool.Close() }

func (p *Postgres) BeginIdempotent(ctx context.Context, merchantID, key string, hash []byte) (charges.Record, bool, error) {
	tag, err := p.pool.Exec(ctx,
		`INSERT INTO idempotency_keys (merchant_id, idem_key, request_hash) VALUES ($1, $2, $3)
		 ON CONFLICT (merchant_id, idem_key) DO NOTHING`, merchantID, key, hash)
	if err != nil {
		return charges.Record{}, false, err
	}
	if tag.RowsAffected() == 1 {
		return charges.Record{}, true, nil
	}
	rec, _, err := p.GetIdempotent(ctx, merchantID, key)
	return rec, false, err
}

func (p *Postgres) GetIdempotent(ctx context.Context, merchantID, key string) (charges.Record, bool, error) {
	var rec charges.Record
	var status *int
	err := p.pool.QueryRow(ctx,
		`SELECT request_hash, response_status, response_body FROM idempotency_keys
		 WHERE merchant_id = $1 AND idem_key = $2`, merchantID, key).Scan(&rec.RequestHash, &status, &rec.Body)
	if errors.Is(err, pgx.ErrNoRows) {
		return charges.Record{}, false, nil
	}
	if err != nil {
		return charges.Record{}, false, err
	}
	if status != nil {
		rec.Status = *status
	}
	return rec, true, nil
}

func (p *Postgres) AbortIdempotent(ctx context.Context, merchantID, key string) error {
	_, err := p.pool.Exec(ctx,
		`DELETE FROM idempotency_keys WHERE merchant_id = $1 AND idem_key = $2 AND response_status IS NULL`, merchantID, key)
	return err
}

// CreateCharge inserts the charge only while its idempotency record is still
// in progress. The row lock stops recovery from freeing the key at the same time.
func (p *Postgres) CreateCharge(ctx context.Context, c charges.Charge) error {
	tag, err := p.pool.Exec(ctx,
		`INSERT INTO charges (charge_id, merchant_id, idem_key, token, bin, last4, amount_minor, currency, status)
		 SELECT $1, k.merchant_id, k.idem_key, $4, $5, $6, $7, $8, $9
		 FROM idempotency_keys k
		 WHERE k.merchant_id = $2 AND k.idem_key = $3 AND k.response_status IS NULL
		 FOR KEY SHARE OF k`,
		c.ID, c.MerchantID, c.IdemKey, c.Token, c.BIN, c.Last4, c.AmountMinor, c.Currency, c.Status)
	if err == nil && tag.RowsAffected() == 0 {
		return errors.New("idempotency record is gone")
	}
	return err
}

func (p *Postgres) FinishCharge(ctx context.Context, c charges.Charge, httpStatus int, body []byte, work charges.OutboxKind) error {
	return p.finish(ctx, c, charges.StatusPending, httpStatus, body, work)
}

// finish moves a charge from one status to its final one, stores the response
// and queues follow-up work, all in one transaction.
func (p *Postgres) finish(ctx context.Context, c charges.Charge, from string, httpStatus int, body []byte, work charges.OutboxKind) error {
	return pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx,
			`UPDATE charges SET status = $2, issuer_id = NULLIF($3, ''), response_code = $4,
			        auth_code = NULLIF($5, ''), updated_at = now()
			 WHERE charge_id = $1 AND status = $6`,
			c.ID, c.Status, c.IssuerID, c.ResponseCode, c.AuthCode, from)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return charges.ErrNotPending
		}
		if work != charges.NoWork {
			if _, err := tx.Exec(ctx, `INSERT INTO outbox (charge_id, kind) VALUES ($1, $2)`, c.ID, string(work)); err != nil {
				return err
			}
		}
		_, err = tx.Exec(ctx,
			`UPDATE idempotency_keys SET response_status = $3, response_body = $4
			 WHERE merchant_id = $1 AND idem_key = $2`, c.MerchantID, c.IdemKey, httpStatus, body)
		return err
	})
}

const chargeColumns = `c.charge_id::text, c.merchant_id, COALESCE(c.idem_key, ''), c.token, COALESCE(c.bin, ''),
	COALESCE(c.last4, ''), c.amount_minor, c.currency, c.status, COALESCE(c.issuer_id, ''),
	COALESCE(c.response_code, ''), COALESCE(c.auth_code, ''), c.created_at`

func chargeFields(c *charges.Charge) []any {
	return []any{&c.ID, &c.MerchantID, &c.IdemKey, &c.Token, &c.BIN, &c.Last4, &c.AmountMinor, &c.Currency,
		&c.Status, &c.IssuerID, &c.ResponseCode, &c.AuthCode, &c.CreatedAt}
}

func (p *Postgres) GetCharge(ctx context.Context, merchantID, chargeID string) (charges.Charge, bool, error) {
	var c charges.Charge
	err := p.pool.QueryRow(ctx,
		`SELECT `+chargeColumns+` FROM charges c WHERE c.charge_id = $1 AND c.merchant_id = $2`,
		chargeID, merchantID).Scan(chargeFields(&c)...)
	if errors.Is(err, pgx.ErrNoRows) {
		return charges.Charge{}, false, nil
	}
	return c, err == nil, err
}
