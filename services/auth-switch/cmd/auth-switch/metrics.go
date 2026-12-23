package main

import (
	"errors"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/AmeyaMprojects/cardswitch/services/auth-switch/internal/breaker"
	"github.com/AmeyaMprojects/cardswitch/services/auth-switch/internal/issuerclient"
)

var (
	authorizations = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "cardswitch_authorizations_total",
		Help: "Authorizations by issuer and outcome (a response code, or why there was none).",
	}, []string{"issuer", "outcome"})
	reversals = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "cardswitch_reversals_total",
		Help: "Reversals sent to issuers.",
	}, []string{"result"})
)

func outcome(resp issuerclient.AuthResponse, err error) string {
	switch {
	case err == nil:
		return resp.ResponseCode
	case errors.Is(err, issuerclient.ErrUnknownOutcome):
		return "unknown"
	case errors.Is(err, breaker.ErrOpen):
		return "breaker_open"
	case errors.Is(err, issuerclient.ErrUnavailable):
		return "unavailable"
	}
	return "error"
}

func countReversal(err error) {
	result := "acknowledged"
	if err != nil {
		result = "failed"
	}
	reversals.WithLabelValues(result).Inc()
}

// breakerCollector reads breaker states at scrape time.
type breakerCollector struct{ client *issuerclient.Client }

var breakerDesc = prometheus.NewDesc("cardswitch_breaker_open",
	"1 while the issuer's circuit breaker is open or half-open.", []string{"issuer"}, nil)

func (c breakerCollector) Describe(ch chan<- *prometheus.Desc) { ch <- breakerDesc }

func (c breakerCollector) Collect(ch chan<- prometheus.Metric) {
	for issuer, state := range c.client.BreakerStates() {
		v := 1.0
		if state == "closed" {
			v = 0
		}
		ch <- prometheus.MustNewConstMetric(breakerDesc, prometheus.GaugeValue, v, issuer)
	}
}
