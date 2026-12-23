// Package metrics defines the gateway's Prometheus metrics.
package metrics

import (
	"context"
	"log"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/AmeyaMprojects/cardswitch/services/gateway/internal/charges"
)

var (
	chargeSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "cardswitch_charge_duration_seconds",
		Help:    "Time to answer POST /v1/charges.",
		Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10},
	}, []string{"status", "replayed"})
	outboxDeliveries = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "cardswitch_outbox_deliveries_total",
		Help: "Outbox delivery attempts.",
	}, []string{"kind", "result"})
	recovered = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "cardswitch_recovered_charges_total",
		Help: "Attempts to reverse charges left unfinished.",
	}, []string{"result"})
	outboxPending = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "cardswitch_outbox_pending",
		Help: "Undelivered outbox items.",
	})
	outboxOldest = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "cardswitch_outbox_oldest_seconds",
		Help: "Age of the oldest undelivered outbox item.",
	})
)

func Charge(res charges.Result, took time.Duration) {
	chargeSeconds.WithLabelValues(strconv.Itoa(res.HTTPStatus), strconv.FormatBool(res.Replayed)).Observe(took.Seconds())
}

func Outbox(kind charges.OutboxKind, err error) {
	outboxDeliveries.WithLabelValues(string(kind), result(err)).Inc()
}

func Recovered(err error) { recovered.WithLabelValues(result(err)).Inc() }

func result(err error) string {
	if err != nil {
		return "error"
	}
	return "ok"
}

// WatchBacklog refreshes the outbox gauges until ctx ends.
func WatchBacklog(ctx context.Context, backlog func(context.Context) (int64, time.Duration, error)) {
	t := time.NewTicker(5 * time.Second)
	defer t.Stop()
	for {
		if n, oldest, err := backlog(ctx); err == nil {
			outboxPending.Set(float64(n))
			outboxOldest.Set(oldest.Seconds())
		} else if ctx.Err() == nil {
			log.Printf("outbox backlog: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
