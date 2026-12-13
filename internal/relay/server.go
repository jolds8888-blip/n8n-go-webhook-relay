// Package relay implements the HTTP webhook ingestion gateway, bounded async worker pool,
// exponential backoff delivery to n8n, Dead-Letter Queue persistence, and live web UI.
package relay

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jolds8888-blip/n8n-go-webhook-relay/internal/dlq"
	"github.com/jolds8888-blip/n8n-go-webhook-relay/internal/notify"
	"github.com/jolds8888-blip/n8n-go-webhook-relay/internal/security"
)

//go:embed ui.html
var embeddedUIHTML []byte

// Config configures the Go webhook relay engine.
type Config struct {
	N8NBaseURL   string
	WebhookPath  string // e.g. "/webhook" or "/webhook-test"
	HMACSecret   string
	Workers      int
	QueueSize    int
	MaxRetries   int
	BaseBackoff  time.Duration
	DedupeTTL    time.Duration
	RatePerSec   float64
	MaxBodyBytes int64
}

// Job represents one queued webhook delivery for n8n.
type Job struct {
	ID      string
	Flow    string
	Headers map[string]string
	Payload []byte
}

// MetricsSnapshot holds atomic relay counters rendered by /metrics and the UI.
type MetricsSnapshot struct {
	Accepted        int64 `json:"accepted"`
	Forwarded       int64 `json:"forwarded"`
	Deduplicated    int64 `json:"deduplicated"`
	RejectedAuth    int64 `json:"rejected_auth"`
	RejectedRate    int64 `json:"rejected_rate"`
	Retries         int64 `json:"retries"`
	DLQPushed       int64 `json:"dlq_pushed"`
	DLQPending      int   `json:"dlq_pending"`
	TelegramEnabled bool  `json:"telegram_enabled"`
}

type tokenBucket struct {
	mu         sync.Mutex
	rate       float64
	burst      float64
	tokens     float64
	lastRefill time.Time
}

func newTokenBucket(ratePerSec float64) *tokenBucket {
	if ratePerSec <= 0 {
		return nil
	}
	burst := ratePerSec * 2
	if burst < 5 {
		burst = 5
	}
	return &tokenBucket{rate: ratePerSec, burst: burst, tokens: burst, lastRefill: time.Now()}
}

func (tb *tokenBucket) Allow() bool {
	if tb == nil {
		return true
	}
	now := time.Now()
	tb.mu.Lock()
	defer tb.mu.Unlock()
	elapsed := now.Sub(tb.lastRefill).Seconds()
	tb.tokens = minFloat(tb.burst, tb.tokens+elapsed*tb.rate)
	tb.lastRefill = now
	if tb.tokens < 1.0 {
		return false
	}
	tb.tokens -= 1.0
	return true
}

func minFloat(a, b float64) float64 {
	if a < b {
		return a
	}
	return b
}

// Server orchestrates secure webhook ingestion and async delivery to n8n.
type Server struct {
	cfg     Config
	dlq     *dlq.Store
	tg      *notify.TelegramClient
	dedupe  *security.IdempotencyCache
	limiter *tokenBucket
	http    *http.Client
	queue   chan Job
	wg      sync.WaitGroup

	accepted     atomic.Int64
	forwarded    atomic.Int64
	deduplicated atomic.Int64
	rejectedAuth atomic.Int64
	rejectedRate atomic.Int64
	retries      atomic.Int64
	dlqPushed    atomic.Int64
}

// NewServer initializes workers and validates defaults.
func NewServer(cfg Config, store *dlq.Store, tg *notify.TelegramClient) *Server {
	if cfg.WebhookPath == "" {
		cfg.WebhookPath = "/webhook"
	}
	if cfg.Workers <= 0 {
		cfg.Workers = 8
	}
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = 1024
	}
	if cfg.MaxRetries <= 0 {
		cfg.MaxRetries = 4
	}
	if cfg.BaseBackoff <= 0 {
		cfg.BaseBackoff = 250 * time.Millisecond
	}
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = 1 << 20 // 1 MB
	}
	return &Server{
		cfg:     cfg,
		dlq:     store,
		tg:      tg,
		dedupe:  security.NewIdempotencyCache(cfg.DedupeTTL),
		limiter: newTokenBucket(cfg.RatePerSec),
		http:    &http.Client{Timeout: 12 * time.Second},
		queue:   make(chan Job, cfg.QueueSize),
	}
}

// Start launches the bounded worker pool until ctx is canceled.
func (s *Server) Start(ctx context.Context) {
	for i := 0; i < s.cfg.Workers; i++ {
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case job, ok := <-s.queue:
					if !ok {
						return
					}
					s.processJob(ctx, job)
				}
			}
		}()
	}
}

// Wait blocks until queued workers finish after context cancellation.
func (s *Server) Wait() {
	s.wg.Wait()
}

// Handler returns the HTTP router for ingestion, metrics, DLQ replay, and embedded UI.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/", s.handleUI)
	mux.HandleFunc("/healthz", s.handleHealth)
	mux.HandleFunc("/metrics", s.handleMetrics)
	mux.HandleFunc("/dlq", s.handleDLQList)
	mux.HandleFunc("/dlq/replay", s.handleDLQReplay)
	mux.HandleFunc("/webhook/", s.handleWebhook)
	return mux
}

func (s *Server) handleUI(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write(embeddedUIHTML)
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "queue_len": len(s.queue)})
}

// Metrics computes live counters including current disk DLQ item count.
func (s *Server) Metrics() MetricsSnapshot {
	dlqLen := 0
	if items, err := s.dlq.List(0); err == nil {
		dlqLen = len(items)
	}
	return MetricsSnapshot{
		Accepted:        s.accepted.Load(),
		Forwarded:       s.forwarded.Load(),
		Deduplicated:    s.deduplicated.Load(),
		RejectedAuth:    s.rejectedAuth.Load(),
		RejectedRate:    s.rejectedRate.Load(),
		Retries:         s.retries.Load(),
		DLQPushed:       s.dlqPushed.Load(),
		DLQPending:      dlqLen,
		TelegramEnabled: s.tg != nil && s.tg.Enabled(),
	}
}

func (s *Server) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.Metrics())
}

func (s *Server) handleDLQList(w http.ResponseWriter, _ *http.Request) {
	items, err := s.dlq.List(50)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"count": len(items), "items": items})
}

func (s *Server) handleDLQReplay(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	replayed, errs := s.ReplayAll(r.Context())
	writeJSON(w, http.StatusOK, map[string]any{"replayed": replayed, "errors": errs})
}

// ReplayAll re-enqueues saved Dead-Letter Queue envelopes and clears successfully queued items.
func (s *Server) ReplayAll(_ context.Context) (int, int) {
	items, err := s.dlq.List(0)
	if err != nil {
		return 0, 1
	}
	okCount := 0
	errCount := 0
	for _, it := range items {
		job := Job{ID: it.ID, Flow: it.Flow, Headers: it.Headers, Payload: it.Payload}
		select {
		case s.queue <- job:
			_ = s.dlq.Delete(it.ID)
			okCount++
		default:
			errCount++
		}
	}
	return okCount, errCount
}

func (s *Server) handleWebhook(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if !s.limiter.Allow() {
		s.rejectedRate.Add(1)
		writeJSON(w, http.StatusTooManyRequests, map[string]string{"error": "rate limit exceeded"})
		return
	}
	flow := strings.TrimPrefix(r.URL.Path, "/webhook/")
	flow = strings.Trim(flow, "/")
	if flow == "" || strings.Contains(flow, "..") {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid flow slug"})
		return
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, s.cfg.MaxBodyBytes))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "failed reading body"})
		return
	}

	sig := r.Header.Get("X-Relay-Signature")
	if sig == "" {
		sig = r.Header.Get("X-Hub-Signature-256")
	}
	if !security.VerifyHMAC(s.cfg.HMACSecret, body, sig) {
		s.rejectedAuth.Add(1)
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid HMAC signature"})
		return
	}

	idemKey := r.Header.Get("X-Idempotency-Key")
	if idemKey != "" && s.dedupe.SeenOrRecord(flow+":"+idemKey) {
		s.deduplicated.Add(1)
		writeJSON(w, http.StatusOK, map[string]any{"status": "duplicate_ignored", "key": idemKey})
		return
	}

	id := fmt.Sprintf("evt-%d", time.Now().UnixNano())
	job := Job{
		ID:      id,
		Flow:    flow,
		Headers: map[string]string{"Content-Type": r.Header.Get("Content-Type"), "X-Idempotency-Key": idemKey},
		Payload: body,
	}
	select {
	case s.queue <- job:
		s.accepted.Add(1)
		writeJSON(w, http.StatusAccepted, map[string]any{"status": "queued", "id": id, "flow": flow})
	default:
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "relay queue saturated"})
	}
}

func (s *Server) processJob(ctx context.Context, job Job) {
	targetURL := strings.TrimRight(s.cfg.N8NBaseURL, "/") + s.cfg.WebhookPath + "/" + job.Flow
	var lastErr error

	for attempt := 1; attempt <= s.cfg.MaxRetries; attempt++ {
		if ctx.Err() != nil {
			lastErr = ctx.Err()
			break
		}
		err := s.forwardOnce(ctx, targetURL, job)
		if err == nil {
			s.forwarded.Add(1)
			return
		}
		lastErr = err
		if attempt < s.cfg.MaxRetries {
			s.retries.Add(1)
			delay := s.cfg.BaseBackoff * time.Duration(1<<(attempt-1))
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				lastErr = ctx.Err()
				break
			case <-timer.C:
			}
		}
	}

	errMsg := "delivery failed"
	if lastErr != nil {
		errMsg = lastErr.Error()
	}
	_ = s.dlq.Save(dlq.DeadLetter{
		ID:       job.ID,
		Flow:     job.Flow,
		Headers:  job.Headers,
		Payload:  json.RawMessage(job.Payload),
		Error:    errMsg,
		Attempts: s.cfg.MaxRetries,
	})
	s.dlqPushed.Add(1)

	if s.tg != nil && s.tg.Enabled() {
		alertCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = s.tg.Alert(alertCtx, fmt.Sprintf("[n8n-go-webhook-relay] DLQ ALERT\nFlow: %s\nID: %s\nError: %s", job.Flow, job.ID, errMsg))
		cancel()
	}
}

func (s *Server) forwardOnce(ctx context.Context, targetURL string, job Job) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(job.Payload))
	if err != nil {
		return err
	}
	ct := job.Headers["Content-Type"]
	if ct == "" {
		ct = "application/json"
	}
	req.Header.Set("Content-Type", ct)
	req.Header.Set("X-Relayed-By", "n8n-go-webhook-relay")
	if k := job.Headers["X-Idempotency-Key"]; k != "" {
		req.Header.Set("X-Idempotency-Key", k)
	}
	resp, err := s.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 256))
		return fmt.Errorf("n8n returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
