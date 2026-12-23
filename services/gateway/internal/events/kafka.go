// Package events publishes auth.approved, which settlement consumes.
package events

import (
	"context"
	"encoding/json"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/AmeyaMprojects/cardswitch/services/gateway/internal/charges"
)

const TopicApproved = "auth.approved"

type approved struct {
	ChargeID     string    `json:"charge_id"`
	MerchantID   string    `json:"merchant_id"`
	Token        string    `json:"token"`
	IssuerID     string    `json:"issuer_id"`
	AmountMinor  int64     `json:"amount_minor"`
	Currency     string    `json:"currency"`
	ResponseCode string    `json:"response_code"`
	AuthCode     string    `json:"auth_code"`
	OccurredAt   time.Time `json:"occurred_at"`
}

type writer interface {
	WriteMessages(ctx context.Context, msgs ...kafka.Message) error
	Close() error
}

type Kafka struct{ w writer }

func NewKafka(brokers ...string) *Kafka {
	return &Kafka{w: &kafka.Writer{
		Addr:                   kafka.TCP(brokers...),
		Topic:                  TopicApproved,
		Balancer:               &kafka.Hash{},
		RequiredAcks:           kafka.RequireAll,
		AllowAutoTopicCreation: true,
		BatchTimeout:           5 * time.Millisecond, // the default waits up to 1s to fill a batch
	}}
}

// Approved publishes the event keyed by merchant, so one merchant's events
// share a partition. OccurredAt is the charge's creation time, so redelivery
// produces the same event and the charge settles in the window it was made in.
func (k *Kafka) Approved(ctx context.Context, c charges.Charge) error {
	value, err := json.Marshal(approved{
		ChargeID: c.ID, MerchantID: c.MerchantID, Token: c.Token, IssuerID: c.IssuerID,
		AmountMinor: c.AmountMinor, Currency: c.Currency, ResponseCode: c.ResponseCode,
		AuthCode: c.AuthCode, OccurredAt: c.CreatedAt.UTC(),
	})
	if err != nil {
		return err
	}
	return k.w.WriteMessages(ctx, kafka.Message{Key: []byte(c.MerchantID), Value: value})
}

func (k *Kafka) Close() error { return k.w.Close() }
