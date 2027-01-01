package main

import (
	"testing"

	"remnanode-exporter/internal/config"
)

// The panel publishes to database 1 unless REDIS_DB says otherwise. Reading
// another one raises no error, the tables just stay empty.
func TestNewRedisDatabase(t *testing.T) {
	t.Setenv("REDIS_URL", "")
	t.Setenv("CLICKHOUSE_PASSWORD", "x")
	cfg, err := config.Load()
	if err != nil {
		t.Fatal(err)
	}
	for url, want := range map[string]int{
		cfg.RedisURL:                      1,
		"unix:///run/valkey.sock?db=3":    3,
		"redis://user:pass@valkey:6379/1": 1,
	} {
		c, err := newRedis(url)
		if err != nil {
			t.Fatalf("%s: %v", url, err)
		}
		if got := c.Options().DB; got != want {
			t.Errorf("%s: database %d, want %d", url, got, want)
		}
		_ = c.Close()
	}
}
