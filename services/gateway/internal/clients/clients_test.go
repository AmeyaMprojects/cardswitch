package clients

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/AmeyaMprojects/cardswitch/services/gateway/internal/charges"
)

func TestVaultReusesTLSConnection(t *testing.T) {
	var conns atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte(`{"token":"tok"}`))
		w.(http.Flusher).Flush() // chunked, like Spring's replies
	}))
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			conns.Add(1)
		}
	}
	srv.StartTLS()
	defer srv.Close()
	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())

	v := NewVault(srv.URL, &tls.Config{RootCAs: pool})
	for range 20 {
		if _, err := v.Tokenize(context.Background(), "4111111111111111"); err != nil {
			t.Fatal(err)
		}
	}
	if n := conns.Load(); n != 1 {
		t.Fatalf("20 calls opened %d connections, want 1", n)
	}
}

func TestStatusMapping(t *testing.T) {
	code := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(code)
		w.Write([]byte(`{"response_code":"91","outcome_unknown":true}`))
	}))
	defer srv.Close()
	ctx := context.Background()

	code = http.StatusUnprocessableEntity
	if _, err := NewVault(srv.URL, nil).Tokenize(ctx, "1"); !errors.Is(err, charges.ErrInvalidCard) {
		t.Fatalf("422 from the vault: err = %v, want ErrInvalidCard", err)
	}
	code = http.StatusBadGateway
	resp, err := NewSwitch(srv.URL).Authorize(ctx, charges.SwitchRequest{})
	if err != nil || resp.ResponseCode != "91" || !resp.OutcomeUnknown {
		t.Fatalf("a 502 from the switch carries a decline: %+v, %v", resp, err)
	}
	if err := NewSwitch(srv.URL).Reverse(ctx, charges.Charge{}); err == nil {
		t.Fatal("a 502 for a reversal means it was not acknowledged")
	}
}
