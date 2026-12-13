package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/jolds8888-blip/n8n-go-webhook-relay/internal/dlq"
	"github.com/jolds8888-blip/n8n-go-webhook-relay/internal/notify"
	"github.com/jolds8888-blip/n8n-go-webhook-relay/internal/relay"
)

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envInt(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return fallback
}

func main() {
	listenAddr := flag.String("listen", envOr("RELAY_LISTEN_ADDR", ":8088"), "HTTP listen address")
	n8nURL := flag.String("n8n-url", envOr("N8N_BASE_URL", "http://localhost:5678"), "Upstream n8n base URL")
	hmacSecret := flag.String("hmac-secret", envOr("RELAY_HMAC_SECRET", ""), "Optional HMAC-SHA256 verification secret")
	dlqDir := flag.String("dlq-dir", envOr("RELAY_DLQ_DIR", "./dlq_data"), "Directory for atomic DLQ JSON files")
	workers := flag.Int("workers", envInt("RELAY_WORKERS", 8), "Concurrent forwarding goroutines")
	ratePerSec := flag.Float64("rate", 100.0, "Ingress requests/sec token bucket rate (0 = unlimited)")
	flag.Parse()

	store, err := dlq.NewStore(*dlqDir)
	if err != nil {
		log.Fatalf("dlq store init error: %v", err)
	}

	tg := notify.NewTelegramClient(os.Getenv("TELEGRAM_BOT_TOKEN"), os.Getenv("TELEGRAM_CHAT_ID"), "")
	srv := relay.NewServer(relay.Config{
		N8NBaseURL:  *n8nURL,
		HMACSecret:  *hmacSecret,
		Workers:     *workers,
		RatePerSec:  *ratePerSec,
		MaxRetries:  4,
		BaseBackoff: 300 * time.Millisecond,
	}, store, tg)

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	srv.Start(ctx)

	httpSrv := &http.Server{
		Addr:              *listenAddr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		<-ctx.Done()
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutCancel()
		_ = httpSrv.Shutdown(shutCtx)
	}()

	log.Printf("n8n-go-webhook-relay listening on %s -> upstream %s (telegram=%v)", *listenAddr, *n8nURL, tg.Enabled())
	if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("http serve error: %v", err)
	}
	srv.Wait()
}
