package config

import (
	"fmt"
	"log/slog"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/HaseethVardhan/go-task-queue/internal/logging"
	"github.com/HaseethVardhan/go-task-queue/internal/storage/postgres"
	"github.com/HaseethVardhan/go-task-queue/internal/storage/redis"
	"github.com/HaseethVardhan/go-task-queue/internal/task"
)

const (
	BackendPostgres = "postgres"
	BackendRedis    = "redis"
)

// Config holds all runtime configuration loaded from environment variables.
type Config struct {
	StorageBackend string
	DatabaseURL    string

	// Redis Connection & Pool
	RedisAddr         string
	RedisPassword     string
	RedisDB           int
	RedisDialTimeout  time.Duration
	RedisReadTimeout  time.Duration
	RedisWriteTimeout time.Duration
	RedisPoolSize     int
	RedisMinIdleConns int

	// Application & HTTP Server
	ServerAddr              string
	ServerReadHeaderTimeout time.Duration
	HTTPShutdownTimeout     time.Duration
	MaxRequestBodyBytes     int64
	DLQDefaultLimit         int
	DLQMaxLimit             int
	LogLevel                slog.Level

	// PostgreSQL Connection & Pool
	DBConnectTimeout  time.Duration
	DBMaxOpenConns    int
	DBMaxIdleConns    int
	DBConnMaxLifetime time.Duration

	// Workers, Leases & Retries
	WorkerCount             int
	TaskLeaseDuration       time.Duration
	WorkerHeartbeatInterval time.Duration
	WorkerShutdownTimeout   time.Duration
	WorkerFinalizeTimeout   time.Duration
	WorkerForceExitGrace    time.Duration
	WorkerPollInterval      time.Duration
	WorkerErrorPollInterval time.Duration
	RetryMaxAttempts        int
	RetryBaseDelay          time.Duration
	RetryMaxDelay           time.Duration

	// Metrics Refresher
	MetricsRefreshInterval time.Duration
	MetricsQueryTimeout    time.Duration

	// Simulation
	HashIterations int

	// Profiling (pprof)
	PprofEnabled      bool
	PprofAddr         string
	PprofMutexEnabled bool
	PprofBlockEnabled bool
}

// Default returns a Config populated with safe default values.
func Default() Config {
	return Config{
		StorageBackend: BackendPostgres,

		RedisAddr:         "localhost:6379",
		RedisDialTimeout:  5 * time.Second,
		RedisReadTimeout:  3 * time.Second,
		RedisWriteTimeout: 3 * time.Second,

		ServerAddr:              ":8080",
		ServerReadHeaderTimeout: 5 * time.Second,
		HTTPShutdownTimeout:     5 * time.Second,
		MaxRequestBodyBytes:     1 << 20,
		DLQDefaultLimit:         50,
		DLQMaxLimit:             1000,
		LogLevel:                slog.LevelInfo,

		DBConnectTimeout:  5 * time.Second,
		DBMaxOpenConns:    25,
		DBMaxIdleConns:    5,
		DBConnMaxLifetime: 30 * time.Minute,

		WorkerCount:             3,
		TaskLeaseDuration:       task.DefaultLeaseDuration,
		WorkerHeartbeatInterval: task.DefaultHeartbeatInterval,
		WorkerShutdownTimeout:   15 * time.Second,
		WorkerFinalizeTimeout:   5 * time.Second,
		WorkerForceExitGrace:    250 * time.Millisecond,
		WorkerPollInterval:      100 * time.Millisecond,
		WorkerErrorPollInterval: 1 * time.Second,
		RetryMaxAttempts:        task.DefaultMaxAttempts,
		RetryBaseDelay:          task.DefaultBaseDelay,
		RetryMaxDelay:           task.DefaultMaxDelay,

		MetricsRefreshInterval: 5 * time.Second,
		MetricsQueryTimeout:    3 * time.Second,

		HashIterations: 600_000,

		PprofEnabled:      false,
		PprofAddr:         "127.0.0.1:6060",
		PprofMutexEnabled: false,
		PprofBlockEnabled: false,
	}
}

// Load reads configuration from the process environment, applying defaults for unset values.
func Load() (Config, error) {
	return LoadFromLookup(os.LookupEnv)
}

// LoadFromLookup reads configuration using the supplied environment lookup function.
func LoadFromLookup(lookup func(string) (string, bool)) (Config, error) {
	cfg := Default()

	if val, ok := lookupNonEmpty(lookup, "STORAGE_BACKEND"); ok {
		cfg.StorageBackend = strings.ToLower(val)
	}
	if val, ok := lookupNonEmpty(lookup, "DATABASE_URL"); ok {
		cfg.DatabaseURL = val
	}
	if val, ok := lookupNonEmpty(lookup, "REDIS_ADDR"); ok {
		cfg.RedisAddr = val
	}
	if val, ok := lookupNonEmpty(lookup, "REDIS_PASSWORD"); ok {
		cfg.RedisPassword = val
	}
	if err := parseInt(lookup, "REDIS_DB", &cfg.RedisDB); err != nil {
		return Config{}, err
	}
	if err := parseDuration(lookup, "REDIS_DIAL_TIMEOUT", &cfg.RedisDialTimeout); err != nil {
		return Config{}, err
	}
	if err := parseDuration(lookup, "REDIS_READ_TIMEOUT", &cfg.RedisReadTimeout); err != nil {
		return Config{}, err
	}
	if err := parseDuration(lookup, "REDIS_WRITE_TIMEOUT", &cfg.RedisWriteTimeout); err != nil {
		return Config{}, err
	}
	if err := parseInt(lookup, "REDIS_POOL_SIZE", &cfg.RedisPoolSize); err != nil {
		return Config{}, err
	}
	if err := parseInt(lookup, "REDIS_MIN_IDLE_CONNS", &cfg.RedisMinIdleConns); err != nil {
		return Config{}, err
	}

	if val, ok := lookupNonEmpty(lookup, "SERVER_ADDR"); ok {
		cfg.ServerAddr = val
	}
	if err := parseDuration(lookup, "SERVER_READ_HEADER_TIMEOUT", &cfg.ServerReadHeaderTimeout); err != nil {
		return Config{}, err
	}
	if err := parseDuration(lookup, "HTTP_SHUTDOWN_TIMEOUT", &cfg.HTTPShutdownTimeout); err != nil {
		return Config{}, err
	}
	if err := parseInt64(lookup, "MAX_REQUEST_BODY_BYTES", &cfg.MaxRequestBodyBytes); err != nil {
		return Config{}, err
	}
	if err := parseInt(lookup, "DLQ_DEFAULT_LIMIT", &cfg.DLQDefaultLimit); err != nil {
		return Config{}, err
	}
	if err := parseInt(lookup, "DLQ_MAX_LIMIT", &cfg.DLQMaxLimit); err != nil {
		return Config{}, err
	}
	if val, ok := lookupNonEmpty(lookup, "LOG_LEVEL"); ok {
		lvl, err := logging.ParseLevel(val)
		if err != nil {
			return Config{}, fmt.Errorf("LOG_LEVEL: %w", err)
		}
		cfg.LogLevel = lvl
	}

	if err := parseDuration(lookup, "DB_CONNECT_TIMEOUT", &cfg.DBConnectTimeout); err != nil {
		return Config{}, err
	}
	if err := parseInt(lookup, "DB_MAX_OPEN_CONNS", &cfg.DBMaxOpenConns); err != nil {
		return Config{}, err
	}
	if err := parseInt(lookup, "DB_MAX_IDLE_CONNS", &cfg.DBMaxIdleConns); err != nil {
		return Config{}, err
	}
	if err := parseDuration(lookup, "DB_CONN_MAX_LIFETIME", &cfg.DBConnMaxLifetime); err != nil {
		return Config{}, err
	}

	if err := parseInt(lookup, "WORKER_COUNT", &cfg.WorkerCount); err != nil {
		return Config{}, err
	}
	if err := parseDuration(lookup, "TASK_LEASE_DURATION", &cfg.TaskLeaseDuration); err != nil {
		return Config{}, err
	}
	if err := parseDuration(lookup, "WORKER_HEARTBEAT_INTERVAL", &cfg.WorkerHeartbeatInterval); err != nil {
		return Config{}, err
	}
	if err := parseDuration(lookup, "WORKER_SHUTDOWN_TIMEOUT", &cfg.WorkerShutdownTimeout); err != nil {
		return Config{}, err
	}
	if err := parseDuration(lookup, "WORKER_FINALIZE_TIMEOUT", &cfg.WorkerFinalizeTimeout); err != nil {
		return Config{}, err
	}
	if err := parseDuration(lookup, "WORKER_FORCE_EXIT_GRACE", &cfg.WorkerForceExitGrace); err != nil {
		return Config{}, err
	}
	if err := parseDuration(lookup, "WORKER_POLL_INTERVAL", &cfg.WorkerPollInterval); err != nil {
		return Config{}, err
	}
	if err := parseDuration(lookup, "WORKER_ERROR_POLL_INTERVAL", &cfg.WorkerErrorPollInterval); err != nil {
		return Config{}, err
	}
	if err := parseInt(lookup, "RETRY_MAX_ATTEMPTS", &cfg.RetryMaxAttempts); err != nil {
		return Config{}, err
	}
	if err := parseDuration(lookup, "RETRY_BASE_DELAY", &cfg.RetryBaseDelay); err != nil {
		return Config{}, err
	}
	if err := parseDuration(lookup, "RETRY_MAX_DELAY", &cfg.RetryMaxDelay); err != nil {
		return Config{}, err
	}

	if err := parseDuration(lookup, "METRICS_REFRESH_INTERVAL", &cfg.MetricsRefreshInterval); err != nil {
		return Config{}, err
	}
	if err := parseDuration(lookup, "METRICS_QUERY_TIMEOUT", &cfg.MetricsQueryTimeout); err != nil {
		return Config{}, err
	}
	if err := parseInt(lookup, "HASH_ITERATIONS", &cfg.HashIterations); err != nil {
		return Config{}, err
	}

	if err := parseBool(lookup, "PPROF_ENABLED", &cfg.PprofEnabled); err != nil {
		return Config{}, err
	}
	if val, ok := lookupNonEmpty(lookup, "PPROF_ADDR"); ok {
		cfg.PprofAddr = val
	}
	if err := parseBool(lookup, "PPROF_MUTEX_ENABLED", &cfg.PprofMutexEnabled); err != nil {
		return Config{}, err
	}
	if err := parseBool(lookup, "PPROF_BLOCK_ENABLED", &cfg.PprofBlockEnabled); err != nil {
		return Config{}, err
	}

	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}

	return cfg, nil
}

// Validate checks invariants across configuration fields.
func (c Config) Validate() error {
	switch c.StorageBackend {
	case BackendPostgres, BackendRedis:
	default:
		return fmt.Errorf("invalid STORAGE_BACKEND %q: must be %q or %q", c.StorageBackend, BackendPostgres, BackendRedis)
	}
	if c.StorageBackend == BackendRedis && strings.TrimSpace(c.RedisAddr) == "" {
		return fmt.Errorf("REDIS_ADDR cannot be empty when STORAGE_BACKEND=%s", BackendRedis)
	}
	if c.RedisDB < 0 {
		return fmt.Errorf("REDIS_DB must be >= 0")
	}
	if c.RedisDialTimeout <= 0 {
		return fmt.Errorf("REDIS_DIAL_TIMEOUT must be greater than 0")
	}
	if c.RedisReadTimeout <= 0 {
		return fmt.Errorf("REDIS_READ_TIMEOUT must be greater than 0")
	}
	if c.RedisWriteTimeout <= 0 {
		return fmt.Errorf("REDIS_WRITE_TIMEOUT must be greater than 0")
	}
	if c.RedisPoolSize < 0 {
		return fmt.Errorf("REDIS_POOL_SIZE must be >= 0")
	}
	if c.RedisMinIdleConns < 0 {
		return fmt.Errorf("REDIS_MIN_IDLE_CONNS must be >= 0")
	}

	if strings.TrimSpace(c.ServerAddr) == "" {
		return fmt.Errorf("SERVER_ADDR cannot be empty")
	}
	if c.ServerReadHeaderTimeout <= 0 {
		return fmt.Errorf("SERVER_READ_HEADER_TIMEOUT must be greater than 0")
	}
	if c.HTTPShutdownTimeout <= 0 {
		return fmt.Errorf("HTTP_SHUTDOWN_TIMEOUT must be greater than 0")
	}
	if c.MaxRequestBodyBytes <= 0 {
		return fmt.Errorf("MAX_REQUEST_BODY_BYTES must be greater than 0")
	}
	if c.DLQDefaultLimit <= 0 {
		return fmt.Errorf("DLQ_DEFAULT_LIMIT must be greater than 0")
	}
	if c.DLQMaxLimit < c.DLQDefaultLimit {
		return fmt.Errorf("DLQ_MAX_LIMIT (%d) must be >= DLQ_DEFAULT_LIMIT (%d)", c.DLQMaxLimit, c.DLQDefaultLimit)
	}

	if c.DBConnectTimeout <= 0 {
		return fmt.Errorf("DB_CONNECT_TIMEOUT must be greater than 0")
	}
	if c.DBMaxOpenConns <= 0 {
		return fmt.Errorf("DB_MAX_OPEN_CONNS must be greater than 0")
	}
	if c.DBMaxIdleConns < 0 {
		return fmt.Errorf("DB_MAX_IDLE_CONNS must be >= 0")
	}
	if c.DBMaxIdleConns > c.DBMaxOpenConns {
		return fmt.Errorf("DB_MAX_IDLE_CONNS (%d) must be <= DB_MAX_OPEN_CONNS (%d)", c.DBMaxIdleConns, c.DBMaxOpenConns)
	}
	if c.DBConnMaxLifetime < 0 {
		return fmt.Errorf("DB_CONN_MAX_LIFETIME must be >= 0")
	}

	if c.WorkerCount <= 0 {
		return fmt.Errorf("WORKER_COUNT must be greater than 0")
	}
	if c.TaskLeaseDuration <= 0 {
		return fmt.Errorf("TASK_LEASE_DURATION must be greater than 0")
	}
	if c.WorkerHeartbeatInterval <= 0 {
		return fmt.Errorf("WORKER_HEARTBEAT_INTERVAL must be greater than 0")
	}
	if c.WorkerHeartbeatInterval >= c.TaskLeaseDuration {
		return fmt.Errorf("WORKER_HEARTBEAT_INTERVAL (%s) must be less than TASK_LEASE_DURATION (%s)", c.WorkerHeartbeatInterval, c.TaskLeaseDuration)
	}
	if c.WorkerShutdownTimeout <= 0 {
		return fmt.Errorf("WORKER_SHUTDOWN_TIMEOUT must be greater than 0")
	}
	if c.WorkerFinalizeTimeout <= 0 {
		return fmt.Errorf("WORKER_FINALIZE_TIMEOUT must be greater than 0")
	}
	if c.WorkerForceExitGrace <= 0 {
		return fmt.Errorf("WORKER_FORCE_EXIT_GRACE must be greater than 0")
	}
	if c.WorkerPollInterval <= 0 {
		return fmt.Errorf("WORKER_POLL_INTERVAL must be greater than 0")
	}
	if c.WorkerErrorPollInterval <= 0 {
		return fmt.Errorf("WORKER_ERROR_POLL_INTERVAL must be greater than 0")
	}
	if c.RetryMaxAttempts <= 0 {
		return fmt.Errorf("RETRY_MAX_ATTEMPTS must be greater than 0")
	}
	if c.RetryBaseDelay <= 0 {
		return fmt.Errorf("RETRY_BASE_DELAY must be greater than 0")
	}
	if c.RetryMaxDelay < c.RetryBaseDelay {
		return fmt.Errorf("RETRY_MAX_DELAY (%s) must be >= RETRY_BASE_DELAY (%s)", c.RetryMaxDelay, c.RetryBaseDelay)
	}

	if c.MetricsRefreshInterval <= 0 {
		return fmt.Errorf("METRICS_REFRESH_INTERVAL must be greater than 0")
	}
	if c.MetricsQueryTimeout <= 0 {
		return fmt.Errorf("METRICS_QUERY_TIMEOUT must be greater than 0")
	}
	if c.HashIterations <= 0 {
		return fmt.Errorf("HASH_ITERATIONS must be greater than 0")
	}

	if err := validateLoopbackAddr(c.PprofAddr); err != nil {
		return err
	}

	return nil
}

// DBPoolConfig converts the database pool settings into a postgres.PoolConfig.
func (c Config) DBPoolConfig() postgres.PoolConfig {
	return postgres.PoolConfig{
		MaxOpenConns:    c.DBMaxOpenConns,
		MaxIdleConns:    c.DBMaxIdleConns,
		ConnMaxLifetime: c.DBConnMaxLifetime,
	}
}

// RedisConfig converts the Redis settings into a redis.Config.
func (c Config) RedisConfig() redis.Config {
	return redis.Config{
		Addr:         c.RedisAddr,
		Password:     c.RedisPassword,
		DB:           c.RedisDB,
		DialTimeout:  c.RedisDialTimeout,
		ReadTimeout:  c.RedisReadTimeout,
		WriteTimeout: c.RedisWriteTimeout,
		PoolSize:     c.RedisPoolSize,
		MinIdleConns: c.RedisMinIdleConns,
	}
}

// RetryPolicy converts the retry settings into a task.RetryPolicy.
func (c Config) RetryPolicy() task.RetryPolicy {
	return task.RetryPolicy{
		MaxAttempts: c.RetryMaxAttempts,
		BaseDelay:   c.RetryBaseDelay,
		MaxDelay:    c.RetryMaxDelay,
	}
}

func lookupNonEmpty(lookup func(string) (string, bool), key string) (string, bool) {
	if lookup == nil {
		return "", false
	}
	raw, ok := lookup(key)
	if !ok {
		return "", false
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", false
	}
	return trimmed, true
}

func parseInt(lookup func(string) (string, bool), key string, dst *int) error {
	raw, ok := lookupNonEmpty(lookup, key)
	if !ok {
		return nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return fmt.Errorf("invalid %s %q: %w", key, raw, err)
	}
	*dst = v
	return nil
}

func parseInt64(lookup func(string) (string, bool), key string, dst *int64) error {
	raw, ok := lookupNonEmpty(lookup, key)
	if !ok {
		return nil
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return fmt.Errorf("invalid %s %q: %w", key, raw, err)
	}
	*dst = v
	return nil
}

func parseDuration(lookup func(string) (string, bool), key string, dst *time.Duration) error {
	raw, ok := lookupNonEmpty(lookup, key)
	if !ok {
		return nil
	}
	v, err := time.ParseDuration(raw)
	if err != nil {
		return fmt.Errorf("invalid %s %q: %w", key, raw, err)
	}
	*dst = v
	return nil
}

func parseBool(lookup func(string) (string, bool), key string, dst *bool) error {
	raw, ok := lookupNonEmpty(lookup, key)
	if !ok {
		return nil
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		return fmt.Errorf("invalid %s %q: %w", key, raw, err)
	}
	*dst = v
	return nil
}

func validateLoopbackAddr(addr string) error {
	host, port, err := net.SplitHostPort(strings.TrimSpace(addr))
	if err != nil {
		return fmt.Errorf("PPROF_ADDR %q must be in host:port format: %w", addr, err)
	}
	if strings.TrimSpace(port) == "" {
		return fmt.Errorf("PPROF_ADDR %q must include a port", addr)
	}
	if strings.EqualFold(host, "localhost") {
		return nil
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("PPROF_ADDR %q must bind to localhost or a loopback address (e.g. 127.0.0.1:6060)", addr)
	}
	return nil
}
