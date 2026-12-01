package logsafe

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestClassificationAndRedaction(t *testing.T) {
	for _, tc := range []struct {
		cause       error
		kind, state string
	}{
		{&pgconn.PgError{Code: "42501", Message: "secret", Detail: "private"}, "permission_denied", "42501"},
		{&pgconn.PgError{Code: "42P01", Message: "secret"}, "schema", "42P01"},
		{&pgconn.PgError{Code: "40P01", Detail: "private"}, "deadlock", "40P01"},
		{&pgconn.PgError{Code: "08006"}, "connection", "08006"},
		{&pgconn.PgError{Code: "secret"}, "database", ""},
		{context.DeadlineExceeded, "timeout", ""},
		{context.Canceled, "canceled", ""},
		{&net.OpError{Op: "dial", Addr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 5432}, Err: errors.New("secret")}, "network", ""},
		{errors.New("password=secret; payload=private"), "unknown", ""},
	} {
		t.Run(tc.kind+tc.state, func(t *testing.T) {
			var output bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&output, nil))
			logger.Error("operation failed", Error(fmt.Errorf("sensitive wrapper: %w", tc.cause)))
			for _, forbidden := range []string{"secret", "private", "sensitive wrapper", "127.0.0.1"} {
				if strings.Contains(output.String(), forbidden) {
					t.Fatalf("sensitive data logged: %s", output.String())
				}
			}
			var record struct {
				Error struct {
					Kind  string `json:"kind"`
					State string `json:"sqlstate"`
				} `json:"error"`
			}
			if err := json.Unmarshal(output.Bytes(), &record); err != nil {
				t.Fatal(err)
			}
			if record.Error.Kind != tc.kind || record.Error.State != tc.state {
				t.Fatalf("unexpected classification: %s", output.String())
			}
		})
	}
}
