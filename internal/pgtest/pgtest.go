// Package pgtest gives tests a Postgres database.
package pgtest

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
)

const image = "postgres:17-alpine"

// RequireEnv names a variable that, when set, turns a missing Docker from a skip
// into a failure. CI sets it, or the tests could stop running without anyone
// noticing.
const RequireEnv = "DURABLE_REQUIRE_POSTGRES"

// server starts one container per test binary. testcontainers removes it once
// the process has ended.
var server = sync.OnceValues(func() (string, error) {
	ctx := context.Background()
	c, err := postgres.Run(ctx, image, postgres.BasicWaitStrategies(),
		testcontainers.WithCmdArgs("-c", "max_connections=300"))
	if err != nil {
		return "", err
	}
	return c.ConnectionString(ctx, "sslmode=disable")
})

var databases atomic.Int64

// New returns the URL of a new, empty database. It skips the test when Docker
// isn't available, and fails a benchmark.
func New(t testing.TB) string {
	t.Helper()
	if t, ok := t.(*testing.T); ok && os.Getenv(RequireEnv) == "" {
		testcontainers.SkipIfProviderIsNotHealthy(t)
	}
	base, err := server()
	if err != nil {
		t.Fatalf("start postgres: %v", err)
	}
	conn, err := pgx.Connect(t.Context(), base)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(context.WithoutCancel(t.Context())) }()
	name := fmt.Sprintf("test%d", databases.Add(1))
	if _, err := conn.Exec(t.Context(), "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	u, err := url.Parse(base)
	if err != nil {
		t.Fatal(err)
	}
	u.Path = "/" + name
	return u.String()
}
