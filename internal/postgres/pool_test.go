package postgres_test

import (
	"context"
	"strings"
	"testing"

	"github.com/tunedev/go-resilient-commerce-lab/internal/postgres"
)

// TestNewPoolRejectsAnEmptyDSN guards a silent fallback: pgx parses "" as a
// local socket connection under the OS user, which can reach a real but wrong
// database instead of failing.
func TestNewPoolRejectsAnEmptyDSN(t *testing.T) {
	_, err := postgres.NewPool(context.Background(), "")
	if err == nil {
		t.Fatal("NewPool succeeded with an empty dsn, want error")
	}
	if !strings.Contains(err.Error(), "DATABASE_DSN") {
		t.Errorf("error %q does not name the missing variable", err)
	}
}
