package signature

import (
	"net/http"
	"testing"
	"time"
)

func TestSignatureAndTampering(t *testing.T) {
	secret := "0123456789abcdef0123456789abcdef"
	now := time.Unix(1800000000, 0)
	body := []byte(`{"event":"created"}`)
	headers := http.Header{"X-Webhook-Id": []string{"event-1"}, "X-Webhook-Attempt": []string{"1"}}
	Sign(headers, body, secret, now)
	if headers.Get(SignatureHeader) != "v1=c72e0499b1b5e5aac75bd08f10969c0f1f7c79c9425b4347f43025045cb8fde3" {
		t.Fatal("signature format changed")
	}
	if !Verify(headers, body, secret, now) {
		t.Fatal("valid signature rejected")
	}
	for _, mutate := range []func(http.Header){
		func(h http.Header) { h.Set("X-Webhook-ID", "event-2") },
		func(h http.Header) { h.Set("X-Webhook-Attempt", "2") },
		func(h http.Header) { h.Set("X-Webhook-Attempt", "1.0") },
		func(h http.Header) { h.Set(TimestampHeader, "9223372036854775807") },
		func(h http.Header) { h.Add(SignatureHeader, h.Get(SignatureHeader)) },
		func(h http.Header) { h.Del(SignatureHeader) },
	} {
		h := headers.Clone()
		mutate(h)
		if Verify(h, body, secret, now) {
			t.Fatal("tampering accepted")
		}
	}
	if Verify(headers, []byte(`{"event":"changed"}`), secret, now) || Verify(headers, body, secret+"wrong", now) || Verify(headers, body, secret, now.Add(MaxAge+time.Second)) || Verify(headers, body, secret, now.Add(-MaxAge-time.Second)) {
		t.Fatal("bad body, key or age accepted")
	}
}
