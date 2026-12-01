package worker

import (
	"context"
	"io"
	"log/slog"
	"net/http/httptest"
	"net/netip"
	"testing"
	"time"

	"github.com/pbsav/webhook-delivery-service/internal/domain"
	"github.com/pbsav/webhook-delivery-service/internal/receiver"
)

func TestSignedDeliveryToReceiver(t *testing.T) {
	secret := "0123456789abcdef0123456789abcdef"
	handler, err := receiver.NewHandler(receiver.Config{Status: 204, SigningSecret: secret}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	defer server.Close()
	for _, key := range []string{secret, secret + "wrong", ""} {
		sender, err := NewHTTPSender([]string{server.URL + "/events"}, []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")}, time.Second, key)
		if err != nil {
			t.Fatal(err)
		}
		result := sender.Send(context.Background(), &domain.Webhook{ID: deliveryID, URL: server.URL + "/events", Attempts: 1, Payload: []byte(`{}`)})
		sender.Close()
		if result.Delivered != (key == secret) || result.HTTPStatus == nil {
			t.Fatalf("unexpected result: %+v", result)
		}
		if key != secret && (*result.HTTPStatus != 401 || result.Retryable) {
			t.Fatalf("signature failure: %+v", result)
		}
	}
}
