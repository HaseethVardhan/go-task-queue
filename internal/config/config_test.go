package config

import (
	"log/slog"
	"testing"
	"time"
)

func mapLookup(env map[string]string) func(string) (string, bool) {
	return func(key string) (string, bool) {
		val, ok := env[key]
		return val, ok
	}
}

func TestLoadFromLookup_Defaults(t *testing.T) {
	cfg, err := LoadFromLookup(mapLookup(map[string]string{}))
	if err != nil {
		t.Fatalf("LoadFromLookup() error = %v", err)
	}

	want := Default()
	if cfg != want {
		t.Errorf("cfg = %+v, want %+v", cfg, want)
	}
}

func TestLoadFromLookup_BlankValuesUseDefaults(t *testing.T) {
	cfg, err := LoadFromLookup(mapLookup(map[string]string{
		"STORAGE_BACKEND":          " ",
		"REDIS_ADDR":               "",
		"REDIS_DB":                 "  ",
		"SERVER_ADDR":              "   ",
		"WORKER_COUNT":             "",
		"LOG_LEVEL":                "  ",
		"METRICS_REFRESH_INTERVAL": "\t",
		"PPROF_ENABLED":            "  ",
		"PPROF_ADDR":               "\t",
		"PPROF_MUTEX_ENABLED":      "",
		"PPROF_BLOCK_ENABLED":      " ",
	}))
	if err != nil {
		t.Fatalf("LoadFromLookup() error = %v", err)
	}

	want := Default()
	if cfg != want {
		t.Errorf("cfg = %+v, want %+v", cfg, want)
	}
}

func TestLoadFromLookup_OverridesAllValues(t *testing.T) {
	env := map[string]string{
		"DATABASE_URL":               "postgres://user:pass@localhost:5432/db?sslmode=disable",
		"SERVER_ADDR":                "127.0.0.1:9090",
		"SERVER_READ_HEADER_TIMEOUT": "7s",
		"HTTP_SHUTDOWN_TIMEOUT":      "9s",
		"MAX_REQUEST_BODY_BYTES":     "2097152",
		"DLQ_DEFAULT_LIMIT":          "25",
		"DLQ_MAX_LIMIT":              "500",
		"LOG_LEVEL":                  "DEBUG",
		"DB_CONNECT_TIMEOUT":         "8s",
		"DB_MAX_OPEN_CONNS":          "40",
		"DB_MAX_IDLE_CONNS":          "10",
		"DB_CONN_MAX_LIFETIME":       "1h",
		"WORKER_COUNT":               "6",
		"TASK_LEASE_DURATION":        "45s",
		"WORKER_HEARTBEAT_INTERVAL":  "15s",
		"WORKER_SHUTDOWN_TIMEOUT":    "20s",
		"WORKER_FINALIZE_TIMEOUT":    "6s",
		"WORKER_FORCE_EXIT_GRACE":    "400ms",
		"WORKER_POLL_INTERVAL":       "200ms",
		"WORKER_ERROR_POLL_INTERVAL": "2s",
		"RETRY_MAX_ATTEMPTS":         "7",
		"RETRY_BASE_DELAY":           "250ms",
		"RETRY_MAX_DELAY":            "30s",
		"METRICS_REFRESH_INTERVAL":   "10s",
		"METRICS_QUERY_TIMEOUT":      "4s",
		"HASH_ITERATIONS":            "250000",
		"PPROF_ENABLED":              "true",
		"PPROF_ADDR":                 "127.0.0.1:16060",
		"PPROF_MUTEX_ENABLED":        "true",
		"PPROF_BLOCK_ENABLED":        "true",
	}

	cfg, err := LoadFromLookup(mapLookup(env))
	if err != nil {
		t.Fatalf("LoadFromLookup() error = %v", err)
	}

	if cfg.DatabaseURL != env["DATABASE_URL"] {
		t.Errorf("DatabaseURL = %q, want %q", cfg.DatabaseURL, env["DATABASE_URL"])
	}
	if cfg.ServerAddr != "127.0.0.1:9090" {
		t.Errorf("ServerAddr = %q, want 127.0.0.1:9090", cfg.ServerAddr)
	}
	if cfg.ServerReadHeaderTimeout != 7*time.Second {
		t.Errorf("ServerReadHeaderTimeout = %v, want 7s", cfg.ServerReadHeaderTimeout)
	}
	if cfg.HTTPShutdownTimeout != 9*time.Second {
		t.Errorf("HTTPShutdownTimeout = %v, want 9s", cfg.HTTPShutdownTimeout)
	}
	if cfg.MaxRequestBodyBytes != 2097152 {
		t.Errorf("MaxRequestBodyBytes = %d, want 2097152", cfg.MaxRequestBodyBytes)
	}
	if cfg.DLQDefaultLimit != 25 || cfg.DLQMaxLimit != 500 {
		t.Errorf("DLQ limits = (%d, %d), want (25, 500)", cfg.DLQDefaultLimit, cfg.DLQMaxLimit)
	}
	if cfg.LogLevel != slog.LevelDebug {
		t.Errorf("LogLevel = %v, want DEBUG", cfg.LogLevel)
	}
	if cfg.DBConnectTimeout != 8*time.Second {
		t.Errorf("DBConnectTimeout = %v, want 8s", cfg.DBConnectTimeout)
	}
	if cfg.DBMaxOpenConns != 40 || cfg.DBMaxIdleConns != 10 || cfg.DBConnMaxLifetime != time.Hour {
		t.Errorf("DB pool = (%d, %d, %v), want (40, 10, 1h)", cfg.DBMaxOpenConns, cfg.DBMaxIdleConns, cfg.DBConnMaxLifetime)
	}
	if cfg.WorkerCount != 6 {
		t.Errorf("WorkerCount = %d, want 6", cfg.WorkerCount)
	}
	if cfg.TaskLeaseDuration != 45*time.Second || cfg.WorkerHeartbeatInterval != 15*time.Second {
		t.Errorf("lease/heartbeat = (%v, %v), want (45s, 15s)", cfg.TaskLeaseDuration, cfg.WorkerHeartbeatInterval)
	}
	if cfg.WorkerShutdownTimeout != 20*time.Second || cfg.WorkerFinalizeTimeout != 6*time.Second || cfg.WorkerForceExitGrace != 400*time.Millisecond {
		t.Errorf("worker timeouts = (%v, %v, %v), want (20s, 6s, 400ms)", cfg.WorkerShutdownTimeout, cfg.WorkerFinalizeTimeout, cfg.WorkerForceExitGrace)
	}
	if cfg.WorkerPollInterval != 200*time.Millisecond || cfg.WorkerErrorPollInterval != 2*time.Second {
		t.Errorf("poll intervals = (%v, %v), want (200ms, 2s)", cfg.WorkerPollInterval, cfg.WorkerErrorPollInterval)
	}
	if cfg.RetryMaxAttempts != 7 || cfg.RetryBaseDelay != 250*time.Millisecond || cfg.RetryMaxDelay != 30*time.Second {
		t.Errorf("retry = (%d, %v, %v), want (7, 250ms, 30s)", cfg.RetryMaxAttempts, cfg.RetryBaseDelay, cfg.RetryMaxDelay)
	}
	if cfg.MetricsRefreshInterval != 10*time.Second || cfg.MetricsQueryTimeout != 4*time.Second {
		t.Errorf("metrics = (%v, %v), want (10s, 4s)", cfg.MetricsRefreshInterval, cfg.MetricsQueryTimeout)
	}
	if cfg.HashIterations != 250000 {
		t.Errorf("HashIterations = %d, want 250000", cfg.HashIterations)
	}
	if !cfg.PprofEnabled || cfg.PprofAddr != "127.0.0.1:16060" || !cfg.PprofMutexEnabled || !cfg.PprofBlockEnabled {
		t.Errorf("pprof = (%v, %q, %v, %v), want (true, 127.0.0.1:16060, true, true)",
			cfg.PprofEnabled, cfg.PprofAddr, cfg.PprofMutexEnabled, cfg.PprofBlockEnabled)
	}

	pool := cfg.DBPoolConfig()
	if pool.MaxOpenConns != 40 || pool.MaxIdleConns != 10 || pool.ConnMaxLifetime != time.Hour {
		t.Errorf("DBPoolConfig() = %+v", pool)
	}

	rp := cfg.RetryPolicy()
	if rp.MaxAttempts != 7 || rp.BaseDelay != 250*time.Millisecond || rp.MaxDelay != 30*time.Second {
		t.Errorf("RetryPolicy() = %+v", rp)
	}
}

func TestLoadFromLookup_InvalidValues(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
	}{
		{name: "invalid storage backend", env: map[string]string{"STORAGE_BACKEND": "sqlite"}},
		{name: "negative redis db", env: map[string]string{"REDIS_DB": "-1"}},
		{name: "non-positive redis dial timeout", env: map[string]string{"REDIS_DIAL_TIMEOUT": "0s"}},
		{name: "negative redis pool size", env: map[string]string{"REDIS_POOL_SIZE": "-1"}},
		{name: "invalid int", env: map[string]string{"WORKER_COUNT": "abc"}},
		{name: "zero worker count", env: map[string]string{"WORKER_COUNT": "0"}},
		{name: "invalid int64", env: map[string]string{"MAX_REQUEST_BODY_BYTES": "1mb"}},
		{name: "invalid duration", env: map[string]string{"TASK_LEASE_DURATION": "thirty"}},
		{name: "invalid log level", env: map[string]string{"LOG_LEVEL": "trace"}},
		{name: "dlq max less than default", env: map[string]string{"DLQ_DEFAULT_LIMIT": "100", "DLQ_MAX_LIMIT": "50"}},
		{name: "idle conns exceeds open conns", env: map[string]string{"DB_MAX_OPEN_CONNS": "5", "DB_MAX_IDLE_CONNS": "10"}},
		{name: "negative conn max lifetime", env: map[string]string{"DB_CONN_MAX_LIFETIME": "-1s"}},
		{name: "heartbeat >= lease duration", env: map[string]string{"TASK_LEASE_DURATION": "10s", "WORKER_HEARTBEAT_INTERVAL": "10s"}},
		{name: "retry max delay < base delay", env: map[string]string{"RETRY_BASE_DELAY": "2s", "RETRY_MAX_DELAY": "1s"}},
		{name: "non-positive metrics interval", env: map[string]string{"METRICS_REFRESH_INTERVAL": "0s"}},
		{name: "non-positive hash iterations", env: map[string]string{"HASH_ITERATIONS": "0"}},
		{name: "invalid pprof enabled bool", env: map[string]string{"PPROF_ENABLED": "yes"}},
		{name: "invalid pprof mutex enabled bool", env: map[string]string{"PPROF_MUTEX_ENABLED": "invalid"}},
		{name: "invalid pprof block enabled bool", env: map[string]string{"PPROF_BLOCK_ENABLED": "2"}},
		{name: "pprof wildcard ipv4 addr", env: map[string]string{"PPROF_ADDR": "0.0.0.0:6060"}},
		{name: "pprof empty host addr", env: map[string]string{"PPROF_ADDR": ":6060"}},
		{name: "pprof wildcard ipv6 addr", env: map[string]string{"PPROF_ADDR": "[::]:6060"}},
		{name: "pprof non-loopback ip", env: map[string]string{"PPROF_ADDR": "192.168.1.10:6060"}},
		{name: "pprof missing port", env: map[string]string{"PPROF_ADDR": "127.0.0.1"}},
		{name: "pprof empty port", env: map[string]string{"PPROF_ADDR": "127.0.0.1:"}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := LoadFromLookup(mapLookup(tc.env)); err == nil {
				t.Fatalf("LoadFromLookup(%v) expected error, got nil", tc.env)
			}
		})
	}
}

func TestLoadFromLookup_RedisOverrides(t *testing.T) {
	cfg, err := LoadFromLookup(mapLookup(map[string]string{
		"STORAGE_BACKEND":      "REDIS",
		"REDIS_ADDR":           "127.0.0.1:6380",
		"REDIS_PASSWORD":       "secret",
		"REDIS_DB":             "2",
		"REDIS_DIAL_TIMEOUT":   "7s",
		"REDIS_READ_TIMEOUT":   "4s",
		"REDIS_WRITE_TIMEOUT":  "6s",
		"REDIS_POOL_SIZE":      "30",
		"REDIS_MIN_IDLE_CONNS": "5",
	}))
	if err != nil {
		t.Fatalf("LoadFromLookup() error = %v", err)
	}
	if cfg.StorageBackend != BackendRedis {
		t.Errorf("StorageBackend = %q, want %q", cfg.StorageBackend, BackendRedis)
	}
	rc := cfg.RedisConfig()
	if rc.Addr != "127.0.0.1:6380" || rc.Password != "secret" || rc.DB != 2 ||
		rc.DialTimeout != 7*time.Second || rc.ReadTimeout != 4*time.Second || rc.WriteTimeout != 6*time.Second ||
		rc.PoolSize != 30 || rc.MinIdleConns != 5 {
		t.Errorf("RedisConfig() = %+v", rc)
	}
}

func TestLoadFromLookup_PprofLoopbackVariants(t *testing.T) {
	for _, addr := range []string{"127.0.0.1:6060", "127.0.0.1:0", "localhost:6060", "[::1]:6060"} {
		cfg, err := LoadFromLookup(mapLookup(map[string]string{"PPROF_ADDR": addr}))
		if err != nil {
			t.Fatalf("LoadFromLookup(%q) unexpected error: %v", addr, err)
		}
		if cfg.PprofAddr != addr {
			t.Errorf("PprofAddr = %q, want %q", cfg.PprofAddr, addr)
		}
	}
}
