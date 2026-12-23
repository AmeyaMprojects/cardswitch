// Package main is the CardSwitch API gateway: the merchant-facing entry point.
package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/AmeyaMprojects/cardswitch/services/gateway/internal/charges"
	"github.com/AmeyaMprojects/cardswitch/services/gateway/internal/clients"
	"github.com/AmeyaMprojects/cardswitch/services/gateway/internal/events"
	"github.com/AmeyaMprojects/cardswitch/services/gateway/internal/metrics"
	"github.com/AmeyaMprojects/cardswitch/services/gateway/internal/store"
	"github.com/AmeyaMprojects/cardswitch/services/gateway/internal/worker"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pg, err := store.NewPostgres(ctx, getenv("DATABASE_URL", "postgres://cardswitch:cardswitch@localhost:5432/cardswitch"))
	if err != nil {
		log.Fatalf("postgres: %v", err)
	}
	defer pg.Close()
	locker := store.NewRedisLocker(getenv("REDIS_ADDR", "localhost:6379"))
	defer locker.Close()

	hashKey := os.Getenv("IDEMPOTENCY_HMAC_KEY")
	if len(hashKey) < 32 {
		log.Fatal("IDEMPOTENCY_HMAC_KEY must be at least 32 characters")
	}
	var vaultTLS *tls.Config
	if dir := os.Getenv("TLS_DIR"); dir != "" {
		if vaultTLS, err = clients.ClientTLS(dir+"/ca.crt", dir+"/tls.crt", dir+"/tls.key"); err != nil {
			log.Fatalf("client certificate: %v", err)
		}
	}

	sw := clients.NewSwitch(getenv("SWITCH_URL", "http://localhost:8081"))
	kafka := events.NewKafka(strings.Split(getenv("KAFKA_BOOTSTRAP", "localhost:9092"), ",")...)
	defer kafka.Close()
	outbox := worker.NewOutbox(pg, clients.NewLedger(getenv("LEDGER_URL", "http://localhost:8084")), kafka, sw)
	outbox.Observe = metrics.Outbox
	recovery := &worker.Recovery{Store: pg, Switch: sw, After: recoverAfter(), Interval: 5 * time.Second, Observe: metrics.Recovered}

	svc := charges.NewService(locker, pg, clients.NewVault(getenv("VAULT_URL", "https://localhost:8083"), vaultTLS), sw, []byte(hashKey))
	svc.Notify = outbox.Notify

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok")) })
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.HandleFunc("POST /v1/charges", func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		var req charges.Request
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&req); err != nil {
			http.Error(w, `{"error":"invalid JSON body"}`, http.StatusBadRequest)
			return
		}
		res := svc.Charge(r.Context(), r.Header.Get("Idempotency-Key"), req)
		write(w, res)
		metrics.Charge(res, time.Since(start))
	})
	mux.HandleFunc("GET /v1/charges/{id}", func(w http.ResponseWriter, r *http.Request) {
		write(w, svc.Get(r.Context(), r.URL.Query().Get("merchant_id"), r.PathValue("id")))
	})

	var workers sync.WaitGroup
	for _, run := range []func(context.Context){
		outbox.Run,
		recovery.Run,
		func(ctx context.Context) { metrics.WatchBacklog(ctx, pg.OutboxBacklog) },
	} {
		workers.Add(1)
		go func() {
			defer workers.Done()
			run(ctx)
		}()
	}

	srv := &http.Server{Addr: getenv("LISTEN_ADDR", ":8080"), Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		log.Printf("gateway listening on %s", srv.Addr)
		if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			log.Fatal(err)
		}
	}()
	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	srv.Shutdown(shutdownCtx)
	workers.Wait()
}

func write(w http.ResponseWriter, res charges.Result) {
	w.Header().Set("Content-Type", "application/json")
	if res.Replayed {
		w.Header().Set("Idempotent-Replayed", "true")
	}
	w.WriteHeader(res.HTTPStatus)
	w.Write(res.Body)
}

// recoverAfter is how long a charge may stay unfinished before it is
// reversed. It must exceed the longest a live request can take, about 15s.
func recoverAfter() time.Duration {
	const floor = 20 * time.Second
	d, err := time.ParseDuration(getenv("RECOVER_AFTER", "60s"))
	if err != nil || d < floor {
		log.Fatalf("RECOVER_AFTER must be a duration of at least %s", floor)
	}
	return d
}

func getenv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
