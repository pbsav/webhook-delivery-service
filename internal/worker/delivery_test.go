package worker

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pbsav/webhook-delivery-service/internal/domain"
)

const deliveryID = "00000000-0000-0000-0000-000000000001"

func TestHTTPSenderUnicodeDomain(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.Host, "xn--bcher-kva.invalid:") {
			t.Errorf("unexpected host: %s", r.Host)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	_, port, _ := net.SplitHostPort(strings.TrimPrefix(server.URL, "http://"))
	url := "http://bücher.invalid:" + port + "/events"
	s := testSender(t, url, time.Second)
	s.resolver = resolverFunc(func(_ context.Context, _, host string) ([]netip.Addr, error) {
		if host != "xn--bcher-kva.invalid" {
			t.Errorf("unexpected DNS name: %s", host)
		}
		return []netip.Addr{netip.MustParseAddr("127.0.0.1")}, nil
	})
	result := s.Send(context.Background(), &domain.Webhook{URL: url, Payload: []byte(`{}`)})
	if !result.Delivered || result.Retryable {
		t.Fatalf("Unicode endpoint delivery failed: %+v", result)
	}
	result = s.Send(context.Background(), &domain.Webhook{URL: "http://xn--bcher-kva.invalid:" + port + "/events"})
	if result.Delivered || result.Reason != "webhook endpoint is not allowed" {
		t.Fatalf("exact URL policy changed: %+v", result)
	}
}

func testSender(t *testing.T, endpoint string, timeout time.Duration) *HTTPSender {
	t.Helper()
	s, err := NewHTTPSender([]string{endpoint}, []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")}, timeout)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

func TestHTTPSenderStatusAndHeaders(t *testing.T) {
	for _, code := range []int{200, 204, 302, 400, 401, 403, 429, 500, 503} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				if r.Method != "POST" || r.Header.Get("Content-Type") != "application/json" || r.Header.Get("X-Webhook-ID") != deliveryID || r.Header.Get("X-Webhook-Attempt") != "2" || string(body) != `{"event":"created"}` {
					t.Error("incorrect delivery request")
				}
				w.WriteHeader(code)
			}))
			defer server.Close()
			s := testSender(t, server.URL, time.Second)
			result := s.Send(context.Background(), &domain.Webhook{ID: deliveryID, URL: server.URL, Attempts: 2, Payload: []byte(`{"event":"created"}`)})
			if result.Delivered != (code >= 200 && code < 300) || result.Retryable != (code == 429 || code >= 500) {
				t.Fatalf("code=%d result=%+v", code, result)
			}
		})
	}
}

func TestHTTPSenderDoesNotFollowRedirects(t *testing.T) {
	var redirected atomic.Int64
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { redirected.Add(1) }))
	defer target.Close()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, target.URL, 302) }))
	defer server.Close()
	s := testSender(t, server.URL, time.Second)
	result := s.Send(context.Background(), &domain.Webhook{URL: server.URL})
	if result.Delivered || result.Retryable || redirected.Load() != 0 {
		t.Fatal("redirect escaped endpoint policy")
	}
}

func TestHTTPSenderTimeout(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	defer server.Close()
	s := testSender(t, server.URL, 20*time.Millisecond)
	result := s.Send(context.Background(), &domain.Webhook{URL: server.URL})
	if result.Delivered || !result.Retryable || result.Reason != "delivery timeout" {
		t.Fatalf("result=%+v", result)
	}
}

type resolverFunc func(context.Context, string, string) ([]netip.Addr, error)

func (f resolverFunc) LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error) {
	return f(ctx, network, host)
}

func TestDNSPolicyAndPinnedDial(t *testing.T) {
	s := testSender(t, "http://receiver.test:8081/events", time.Second)
	var dialed string
	s.dial = func(_ context.Context, _ string, address string) (net.Conn, error) {
		dialed = address
		a, b := net.Pipe()
		_ = b.Close()
		return a, nil
	}
	s.resolver = resolverFunc(func(context.Context, string, string) ([]netip.Addr, error) {
		return []netip.Addr{netip.MustParseAddr("127.0.0.2")}, nil
	})
	conn, err := s.dialAllowed(context.Background(), "tcp", "receiver.test:8081")
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	if dialed != "127.0.0.2:8081" {
		t.Fatalf("dialed hostname instead of checked IP: %s", dialed)
	}
	dialed = ""
	s.resolver = resolverFunc(func(context.Context, string, string) ([]netip.Addr, error) {
		return []netip.Addr{netip.MustParseAddr("127.0.0.2"), netip.MustParseAddr("169.254.169.254")}, nil
	})
	result := s.Send(context.Background(), &domain.Webhook{URL: "http://receiver.test:8081/events"})
	if result.Delivered || result.Retryable || dialed != "" {
		t.Fatal("mixed DNS answer was not rejected before dialing")
	}
	result = s.Send(context.Background(), &domain.Webhook{URL: "http://receiver.test:8081/events?extra=1"})
	if result.Delivered || result.Retryable || dialed != "" {
		t.Fatal("different endpoint was allowed")
	}
}

func TestBlockedLiteralIP(t *testing.T) {
	s := testSender(t, "http://169.254.169.254/events", time.Second)
	result := s.Send(context.Background(), &domain.Webhook{URL: "http://169.254.169.254/events"})
	if result.Delivered || result.Retryable || result.Reason != "destination IP is not allowed" {
		t.Fatalf("result=%+v", result)
	}
}
