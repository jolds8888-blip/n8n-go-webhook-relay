// Package security provides constant-time HMAC-SHA256 webhook verification and idempotency tracking.
package security

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"sync"
	"time"
)

// VerifyHMAC validates hex-encoded SHA-256 signatures ("sha256=<hex>" or raw "<hex>") using constant-time comparison.
func VerifyHMAC(secret string, payload []byte, signatureHeader string) bool {
	if secret == "" {
		return true
	}
	sig := strings.TrimSpace(signatureHeader)
	sig = strings.TrimPrefix(sig, "sha256=")
	provided, err := hex.DecodeString(sig)
	if err != nil || len(provided) == 0 {
		return false
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(payload)
	expected := mac.Sum(nil)
	return hmac.Equal(provided, expected)
}

// SignHMAC computes a "sha256=<hex>" signature header for tests and outbound webhook signing.
func SignHMAC(secret string, payload []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(payload)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

// IdempotencyCache tracks recently accepted event keys with bounded TTL eviction.
type IdempotencyCache struct {
	mu      sync.Mutex
	ttl     time.Duration
	entries map[string]time.Time
}

// NewIdempotencyCache constructs a thread-safe deduplication cache.
func NewIdempotencyCache(ttl time.Duration) *IdempotencyCache {
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	return &IdempotencyCache{
		ttl:     ttl,
		entries: make(map[string]time.Time),
	}
}

// SeenOrRecord returns true if key was already observed within TTL; otherwise stores key and returns false.
func (c *IdempotencyCache) SeenOrRecord(key string) bool {
	k := strings.TrimSpace(key)
	if k == "" {
		return false
	}
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()

	if exp, ok := c.entries[k]; ok && now.Before(exp) {
		return true
	}
	if len(c.entries) > 4096 {
		for existing, exp := range c.entries {
			if !now.Before(exp) {
				delete(c.entries, existing)
			}
		}
	}
	c.entries[k] = now.Add(c.ttl)
	return false
}
