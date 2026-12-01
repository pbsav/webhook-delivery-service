package worker

import (
	"bytes"
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"

	"golang.org/x/net/idna"

	"github.com/pbsav/webhook-delivery-service/internal/domain"
	"github.com/pbsav/webhook-delivery-service/internal/endpoint"
	"github.com/pbsav/webhook-delivery-service/internal/signature"
)

type DeliveryResult struct {
	HTTPStatus *int
	Delivered  bool
	Retryable  bool
	Reason     string
}

var errBlockedAddress = errors.New("destination address is not allowed")

type ipResolver interface {
	LookupNetIP(context.Context, string, string) ([]netip.Addr, error)
}

type HTTPSender struct {
	secret      string
	client      *http.Client
	transport   *http.Transport
	allowedURLs map[string]struct{}
	authorities map[string]struct{}
	prefixes    []netip.Prefix
	resolver    ipResolver
	dial        func(context.Context, string, string) (net.Conn, error)
}

func NewHTTPSender(urls []string, prefixes []netip.Prefix, timeout time.Duration, secret ...string) (*HTTPSender, error) {
	if len(urls) == 0 || len(prefixes) == 0 || timeout <= 0 {
		return nil, fmt.Errorf("delivery requires allowed URLs, IP ranges and a positive timeout")
	}
	s := &HTTPSender{allowedURLs: make(map[string]struct{}), authorities: make(map[string]struct{}), prefixes: append([]netip.Prefix(nil), prefixes...), resolver: net.DefaultResolver}
	if len(secret) > 1 || len(secret) == 1 && secret[0] != "" && !signature.ValidSecret(secret[0]) {
		return nil, fmt.Errorf("invalid webhook signing secret length")
	}
	if len(secret) == 1 {
		s.secret = secret[0]
	}
	for _, prefix := range prefixes {
		if !prefix.IsValid() || prefix.Addr().Is4In6() {
			return nil, fmt.Errorf("invalid allowed delivery IP range")
		}
	}
	for _, raw := range urls {
		if !endpoint.ValidURL(raw) {
			return nil, fmt.Errorf("invalid allowed webhook endpoint")
		}
		u, _ := url.Parse(raw)
		host := u.Hostname()
		// Приводим Unicode-домен к тому же виду, что и net/http перед подключением.
		for _, c := range host {
			if c > 127 {
				var err error
				host, err = idna.Lookup.ToASCII(host)
				if err != nil {
					return nil, fmt.Errorf("invalid allowed webhook hostname")
				}
				break
			}
		}
		port := u.Port()
		if port == "" {
			port = "80"
			if u.Scheme == "https" {
				port = "443"
			}
		}
		s.allowedURLs[raw] = struct{}{}
		s.authorities[net.JoinHostPort(strings.ToLower(host), port)] = struct{}{}
	}
	dialer := &net.Dialer{Timeout: timeout, KeepAlive: 30 * time.Second}
	s.dial = dialer.DialContext
	s.transport = &http.Transport{
		// Прокси из окружения обошёл бы проверку IP получателя.
		Proxy: nil, DialContext: s.dialAllowed, ForceAttemptHTTP2: true,
		MaxIdleConns: 16, MaxIdleConnsPerHost: 8, IdleConnTimeout: 60 * time.Second,
		TLSHandshakeTimeout: timeout, ResponseHeaderTimeout: timeout, DisableCompression: true,
	}
	s.client = &http.Client{Transport: s.transport, Timeout: timeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return s, nil
}

func (s *HTTPSender) Close() { s.transport.CloseIdleConnections() }

func (s *HTTPSender) Send(ctx context.Context, task *domain.Webhook) DeliveryResult {
	if _, ok := s.allowedURLs[task.URL]; !ok {
		return DeliveryResult{Reason: "webhook endpoint is not allowed"}
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, task.URL, bytes.NewReader(task.Payload))
	if err != nil {
		return DeliveryResult{Reason: "invalid webhook request"}
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("User-Agent", "webhook-delivery-service/0.5")
	request.Header.Set("X-Webhook-ID", task.ID)
	request.Header.Set("X-Webhook-Attempt", strconv.FormatInt(int64(task.Attempts), 10))
	if s.secret != "" {
		signature.Sign(request.Header, task.Payload, s.secret, time.Now())
	}
	response, err := s.client.Do(request)
	if err != nil {
		if errors.Is(err, errBlockedAddress) {
			return DeliveryResult{Reason: "destination IP is not allowed"}
		}
		var authority x509.UnknownAuthorityError
		var hostname x509.HostnameError
		var invalid x509.CertificateInvalidError
		if errors.As(err, &authority) || errors.As(err, &hostname) || errors.As(err, &invalid) {
			return DeliveryResult{Reason: "TLS certificate verification failed"}
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return DeliveryResult{Retryable: true, Reason: "delivery timeout"}
		}
		// В исходной ошибке может быть URL с секретом в query-параметрах.
		return DeliveryResult{Retryable: true, Reason: "delivery network error"}
	}
	defer response.Body.Close()
	// Читаем не больше 64 КиБ ответа, чтобы переиспользовать соединение.
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 64<<10))
	code := response.StatusCode
	if code >= 200 && code < 300 {
		return DeliveryResult{Delivered: true, HTTPStatus: &code}
	}
	return DeliveryResult{HTTPStatus: &code, Retryable: code == 429 || code >= 500 && code < 600, Reason: fmt.Sprintf("receiver HTTP status %d", code)}
}

func (s *HTTPSender) dialAllowed(ctx context.Context, network, address string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, errBlockedAddress
	}
	if _, ok := s.authorities[net.JoinHostPort(strings.ToLower(host), port)]; !ok {
		return nil, errBlockedAddress
	}
	var addresses []netip.Addr
	if literal, err := netip.ParseAddr(host); err == nil {
		addresses = []netip.Addr{literal}
	} else {
		addresses, err = s.resolver.LookupNetIP(ctx, "ip", host)
		if err != nil {
			return nil, err
		}
	}
	if len(addresses) == 0 {
		return nil, fmt.Errorf("no destination IP addresses")
	}
	// Если DNS вернул хотя бы один запрещённый IP, не подключаемся.
	for _, ip := range addresses {
		ip = ip.Unmap()
		allowed := false
		for _, prefix := range s.prefixes {
			if prefix.Contains(ip) {
				allowed = true
				break
			}
		}
		if !allowed || ip.Zone() != "" {
			return nil, errBlockedAddress
		}
	}
	var lastError error
	for _, ip := range addresses {
		// Подключаемся к проверенному IP, чтобы DNS не разрешался повторно.
		connection, err := s.dial(ctx, network, net.JoinHostPort(ip.Unmap().String(), port))
		if err == nil {
			return connection, nil
		}
		lastError = err
		if ctx.Err() != nil {
			break
		}
	}
	return nil, lastError
}
