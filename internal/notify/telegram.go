// Package notify sends lightweight Telegram operational alerts using pure Go net/http.
package notify

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// TelegramClient dispatches Dead-Letter Queue alerts without third-party dependencies.
type TelegramClient struct {
	Token   string
	ChatID  string
	BaseURL string
	http    *http.Client
}

// NewTelegramClient constructs a pure-stdlib Telegram notifier.
func NewTelegramClient(token string, chatID string, baseURL string) *TelegramClient {
	if baseURL == "" {
		baseURL = "https://api.telegram.org"
	}
	return &TelegramClient{
		Token:   strings.TrimSpace(token),
		ChatID:  strings.TrimSpace(chatID),
		BaseURL: strings.TrimRight(baseURL, "/"),
		http:    &http.Client{Timeout: 10 * time.Second},
	}
}

// Enabled reports whether both bot token and chat ID are configured.
func (c *TelegramClient) Enabled() bool {
	return c != nil && c.Token != "" && c.ChatID != ""
}

// Alert sends a non-blocking notification text to the operator's Telegram chat.
func (c *TelegramClient) Alert(ctx context.Context, text string) error {
	if !c.Enabled() {
		return nil
	}
	body, _ := json.Marshal(map[string]any{
		"chat_id":                  c.ChatID,
		"text":                     text,
		"disable_web_page_preview": true,
	})
	url := fmt.Sprintf("%s/bot%s/sendMessage", c.BaseURL, c.Token)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 256))
		return fmt.Errorf("telegram status %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	return nil
}
