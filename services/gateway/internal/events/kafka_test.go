package events

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/AmeyaMprojects/cardswitch/services/gateway/internal/charges"
)

type fakeWriter struct{ msgs []kafka.Message }

func (f *fakeWriter) WriteMessages(_ context.Context, m ...kafka.Message) error {
	f.msgs = append(f.msgs, m...)
	return nil
}
func (f *fakeWriter) Close() error { return nil }

func TestApproved(t *testing.T) {
	w := &fakeWriter{}
	created := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	c := charges.Charge{ID: "c1", MerchantID: "m_1", IssuerID: "issuer-a", AmountMinor: 1999, Currency: "USD", CreatedAt: created}
	if err := (&Kafka{w}).Approved(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	if string(w.msgs[0].Key) != "m_1" {
		t.Fatalf("key = %q, want the merchant ID", w.msgs[0].Key)
	}
	var got map[string]any
	json.Unmarshal(w.msgs[0].Value, &got)
	if got["charge_id"] != "c1" || got["amount_minor"] != 1999.0 || got["occurred_at"] != "2026-01-02T03:04:05Z" {
		t.Fatalf("payload = %v", got)
	}
}

func TestWriterConfig(t *testing.T) {
	w := NewKafka("kafka:9092").w.(*kafka.Writer)
	if w.Topic != TopicApproved || w.RequiredAcks != kafka.RequireAll || w.BatchTimeout > 50*time.Millisecond {
		t.Fatalf("topic = %q acks = %v batch timeout = %s", w.Topic, w.RequiredAcks, w.BatchTimeout)
	}
}
