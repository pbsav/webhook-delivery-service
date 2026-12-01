package signature

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const TimestampHeader = "X-Webhook-Timestamp"
const SignatureHeader = "X-Webhook-Signature"
const MaxAge = 5 * time.Minute

func ValidSecret(secret string) bool { return len(secret) >= 32 && len(secret) <= 4096 }

func digest(secret, timestamp, id, attempt string, body []byte) []byte {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte("v1." + timestamp + "." + id + "." + attempt + "."))
	mac.Write(body)
	return mac.Sum(nil)
}

func Sign(h http.Header, body []byte, secret string, now time.Time) {
	timestamp := strconv.FormatInt(now.Unix(), 10)
	h.Set(TimestampHeader, timestamp)
	h.Set(SignatureHeader, "v1="+hex.EncodeToString(digest(secret, timestamp, h.Get("X-Webhook-ID"), h.Get("X-Webhook-Attempt"), body)))
}

func Verify(h http.Header, body []byte, secret string, now time.Time) bool {
	if !ValidSecret(secret) {
		return false
	}
	for _, name := range []string{TimestampHeader, SignatureHeader, "X-Webhook-ID", "X-Webhook-Attempt"} {
		if len(h.Values(name)) != 1 || h.Get(name) == "" {
			return false
		}
	}
	timestamp := h.Get(TimestampHeader)
	attempt, err := strconv.ParseInt(h.Get("X-Webhook-Attempt"), 10, 32)
	if err != nil || attempt < 1 || strconv.FormatInt(attempt, 10) != h.Get("X-Webhook-Attempt") || strings.ContainsAny(h.Get("X-Webhook-ID"), ".\r\n") {
		return false
	}
	seconds, err := strconv.ParseInt(timestamp, 10, 64)
	if err != nil || strconv.FormatInt(seconds, 10) != timestamp {
		return false
	}
	// Сравниваем секунды без вычитания int64: чужой timestamp может переполнить разность.
	if seconds < now.Add(-MaxAge).Unix() || seconds > now.Add(MaxAge).Unix() {
		return false
	}
	encoded := h.Get(SignatureHeader)
	if !strings.HasPrefix(encoded, "v1=") || len(encoded) != 67 {
		return false
	}
	received, err := hex.DecodeString(encoded[3:])
	return err == nil && hmac.Equal(received, digest(secret, timestamp, h.Get("X-Webhook-ID"), h.Get("X-Webhook-Attempt"), body))
}
