package relay

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jolds8888-blip/n8n-go-webhook-relay/internal/dlq"
	"github.com/jolds8888-blip/n8n-go-webhook-relay/internal/notify"
	"github.com/jolds8888-blip/n8n-go-webhook-relay/internal/security"
)

func TestWebhookRelayHMACDedupeRetryAndDLQReplay(t *testing.T) {
	var upstreamCalls atomic.Int32
	var shouldFail atomic.Bool
	n8nMock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := upstreamCalls.Add(1)
		// Fail first call on flaky flow, or all calls when shouldFail is true
		if shouldFail.Load() || n == 1 {
			http.Error(w, "n8n busy", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer n8nMock.Close()

	var tgAlerts atomic.Int32
	tgMock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tgAlerts.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer tgMock.Close()

	store, err := dlq.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("dlq init: %v", err)
	}
	tg := notify.NewTelegramClient("test-token", "12345", tgMock.URL)
	srv := NewServer(Config{
		N8NBaseURL:  n8nMock.URL,
		HMACSecret:  "top-secret",
		Workers:     2,
		MaxRetries:  2,
		BaseBackoff: 15 * time.Millisecond,
	}, store, tg)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srv.Start(ctx)

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	payload := []byte(`{"service":"billing","severity":"critical"}`)

	// 1. Invalid signature must be rejected 401
	reqBad, _ := http.NewRequest(http.MethodPost, ts.URL+"/webhook/ops-events", bytes.NewReader(payload))
	reqBad.Header.Set("X-Relay-Signature", "sha256=deadbeef")
	respBad, err := http.DefaultClient.Do(reqBad)
	if err != nil {
		t.Fatalf("bad sig request: %v", err)
	}
	respBad.Body.Close()
	if respBad.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 for bad signature, got %d", respBad.StatusCode)
	}

	// 2. Valid signed request with idempotency key succeeds after retry (1st attempt 503, 2nd attempt 200)
	sig := security.SignHMAC("top-secret", payload)
	reqOK, _ := http.NewRequest(http.MethodPost, ts.URL+"/webhook/ops-events", bytes.NewReader(payload))
	reqOK.Header.Set("X-Relay-Signature", sig)
	reqOK.Header.Set("X-Idempotency-Key", "evt-unique-1")
	respOK, err := http.DefaultClient.Do(reqOK)
	if err != nil {
		t.Fatalf("valid request: %v", err)
	}
	respOK.Body.Close()
	if respOK.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202, got %d", respOK.StatusCode)
	}

	// 3. Duplicate idempotency key returns 200 duplicate_ignored
	reqDup, _ := http.NewRequest(http.MethodPost, ts.URL+"/webhook/ops-events", bytes.NewReader(payload))
	reqDup.Header.Set("X-Relay-Signature", sig)
	reqDup.Header.Set("X-Idempotency-Key", "evt-unique-1")
	respDup, err := http.DefaultClient.Do(reqDup)
	if err != nil {
		t.Fatalf("dup request: %v", err)
	}
	respDup.Body.Close()
	if respDup.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for duplicate, got %d", respDup.StatusCode)
	}

	// Wait for retry recovery
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && srv.Metrics().Forwarded < 1 {
		time.Sleep(15 * time.Millisecond)
	}
	m := srv.Metrics()
	if m.Forwarded != 1 || m.Deduplicated != 1 || m.Retries < 1 {
		t.Fatalf("unexpected metrics after retry: %+v", m)
	}

	// 4. Permanent upstream outage writes to DLQ and sends Telegram alert
	shouldFail.Store(true)
	reqFail, _ := http.NewRequest(http.MethodPost, ts.URL+"/webhook/ops-events", bytes.NewReader(payload))
	reqFail.Header.Set("X-Relay-Signature", sig)
	reqFail.Header.Set("X-Idempotency-Key", "evt-dlq-2")
	respFail, err := http.DefaultClient.Do(reqFail)
	if err != nil {
		t.Fatalf("fail flow request: %v", err)
	}
	respFail.Body.Close()

	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && srv.Metrics().DLQPending < 1 {
		time.Sleep(15 * time.Millisecond)
	}
	if srv.Metrics().DLQPending != 1 || tgAlerts.Load() < 1 {
		t.Fatalf("expected DLQ entry + telegram alert, got metrics=%+v tgAlerts=%d", srv.Metrics(), tgAlerts.Load())
	}

	// 5. Upstream recovers -> /dlq/replay clears DLQ and increments Forwarded to 2
	shouldFail.Store(false)
	respRep, err := http.Post(ts.URL+"/dlq/replay", "application/json", nil)
	if err != nil {
		t.Fatalf("dlq replay: %v", err)
	}
	respRep.Body.Close()

	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && srv.Metrics().Forwarded < 2 {
		time.Sleep(15 * time.Millisecond)
	}
	if finalM := srv.Metrics(); finalM.Forwarded != 2 || finalM.DLQPending != 0 {
		t.Fatalf("expected Forwarded=2 & DLQPending=0 after replay, got %+v", finalM)
	}
}
