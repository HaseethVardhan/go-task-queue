package metrics

import (
	"context"
	"database/sql"
	"net/http"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	goredis "github.com/redis/go-redis/v9"
)

// Collector owns and updates all Prometheus metrics for GoTask.
type Collector struct {
	registry              *prometheus.Registry
	dbStatsOnce           sync.Once
	pgActivityOnce        sync.Once
	redisPoolOnce         sync.Once
	tasksSubmitted        *prometheus.CounterVec
	tasksCompleted        *prometheus.CounterVec
	tasksFailed           *prometheus.CounterVec
	tasksRetried          *prometheus.CounterVec
	taskExecutionDuration *prometheus.HistogramVec
	dbOperationDuration   *prometheus.HistogramVec
	queuePendingTasks     prometheus.Gauge
	queueProcessingTasks  prometheus.Gauge
	queueRetryWaitTasks   prometheus.Gauge
	queueOldestPendingAge prometheus.Gauge
	workersBusy           prometheus.Gauge
	workerLeaseRecoveries prometheus.Counter
}

// New creates and registers all GoTask metrics on a dedicated Prometheus registry.
func New() *Collector {
	reg := prometheus.NewRegistry()

	c := &Collector{
		registry: reg,
		tasksSubmitted: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "tasks_submitted_total",
			Help: "Total number of new tasks saved to PostgreSQL.",
		}, []string{"task_type"}),
		tasksCompleted: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "tasks_completed_total",
			Help: "Total number of tasks that completed successfully.",
		}, []string{"task_type"}),
		tasksFailed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "tasks_failed_total",
			Help: "Total number of tasks that permanently transitioned to failed.",
		}, []string{"task_type"}),
		tasksRetried: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "tasks_retried_total",
			Help: "Total number of task retries scheduled.",
		}, []string{"task_type"}),
		taskExecutionDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "task_execution_duration_seconds",
			Help:    "Duration of task handler executions in seconds.",
			Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60},
		}, []string{"task_type"}),
		dbOperationDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "db_operation_duration_seconds",
			Help:    "Duration of PostgreSQL repository operations split by operation and phase.",
			Buckets: []float64{0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5},
		}, []string{"operation", "phase"}),
		queuePendingTasks: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "queue_pending_tasks",
			Help: "Current number of eligible pending tasks.",
		}),
		queueProcessingTasks: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "queue_processing_tasks",
			Help: "Current number of tasks in processing.",
		}),
		queueRetryWaitTasks: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "queue_retry_wait_tasks",
			Help: "Current number of tasks waiting for retry.",
		}),
		queueOldestPendingAge: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "queue_oldest_pending_age_seconds",
			Help: "Age in seconds of the oldest eligible pending task.",
		}),
		workersBusy: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "workers_busy",
			Help: "Current number of workers actively executing tasks.",
		}),
		workerLeaseRecoveries: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "worker_lease_recoveries_total",
			Help: "Total number of expired task leases successfully reclaimed.",
		}),
	}

	reg.MustRegister(
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		collectors.NewGoCollector(),
		c.tasksSubmitted,
		c.tasksCompleted,
		c.tasksFailed,
		c.tasksRetried,
		c.taskExecutionDuration,
		c.dbOperationDuration,
		c.queuePendingTasks,
		c.queueProcessingTasks,
		c.queueRetryWaitTasks,
		c.queueOldestPendingAge,
		c.workersBusy,
		c.workerLeaseRecoveries,
	)

	return c
}

// WithDBStats registers a database/sql DBStats collector on the metrics registry.
func (c *Collector) WithDBStats(db *sql.DB) *Collector {
	if c == nil || c.registry == nil || db == nil {
		return c
	}
	c.dbStatsOnce.Do(func() {
		c.registry.MustRegister(collectors.NewDBStatsCollector(db, "gotask"))
	})
	return c
}

// WithPGStatActivity registers a scrape-time collector querying PostgreSQL pg_stat_activity.
// Pass a dedicated diagnostic *sql.DB so sampling does not contend with the application pool.
func (c *Collector) WithPGStatActivity(db *sql.DB) *Collector {
	if c == nil || c.registry == nil || db == nil {
		return c
	}
	c.pgActivityOnce.Do(func() {
		c.registry.MustRegister(newPGStatActivityCollector(db))
	})
	return c
}

// WithRedisPoolStats registers a scrape-time collector exposing go-redis client pool statistics.
func (c *Collector) WithRedisPoolStats(client *goredis.Client) *Collector {
	if c == nil || c.registry == nil || client == nil {
		return c
	}
	c.redisPoolOnce.Do(func() {
		c.registry.MustRegister(newRedisPoolCollector(client))
	})
	return c
}

// Handler returns an HTTP handler exposing all registered metrics for Prometheus scraping.
func (c *Collector) Handler() http.Handler {
	if c == nil || c.registry == nil {
		return http.NotFoundHandler()
	}
	return promhttp.HandlerFor(c.registry, promhttp.HandlerOpts{})
}

// TaskSubmitted increments the count of newly created tasks for the given task type.
func (c *Collector) TaskSubmitted(taskType string) {
	if c == nil {
		return
	}
	c.tasksSubmitted.WithLabelValues(taskType).Inc()
}

// TaskCompleted increments the count of completed tasks for the given task type.
func (c *Collector) TaskCompleted(taskType string) {
	if c == nil {
		return
	}
	c.tasksCompleted.WithLabelValues(taskType).Inc()
}

// TaskFailed increments the count of permanently failed tasks for the given task type.
func (c *Collector) TaskFailed(taskType string) {
	if c == nil {
		return
	}
	c.tasksFailed.WithLabelValues(taskType).Inc()
}

// TaskRetried increments the count of scheduled retries for the given task type.
func (c *Collector) TaskRetried(taskType string) {
	if c == nil {
		return
	}
	c.tasksRetried.WithLabelValues(taskType).Inc()
}

// ObserveTaskDuration records the duration of a single handler execution.
func (c *Collector) ObserveTaskDuration(taskType string, duration time.Duration) {
	if c == nil {
		return
	}
	if duration < 0 {
		duration = 0
	}
	c.taskExecutionDuration.WithLabelValues(taskType).Observe(duration.Seconds())
}

// ObserveDBOperationDuration records the total duration of a PostgreSQL repository operation.
func (c *Collector) ObserveDBOperationDuration(operation string, duration time.Duration) {
	c.ObserveDBOperationPhaseDuration(operation, "total", duration)
}

// ObserveDBOperationPhaseDuration records the duration of a specific phase of a repository operation.
func (c *Collector) ObserveDBOperationPhaseDuration(operation, phase string, duration time.Duration) {
	if c == nil || operation == "" || phase == "" {
		return
	}
	if duration < 0 {
		duration = 0
	}
	c.dbOperationDuration.WithLabelValues(operation, phase).Observe(duration.Seconds())
}

// SetQueueStats updates all queue state gauges from a repository snapshot.
func (c *Collector) SetQueueStats(pending, processing, retryWait int, oldestPendingAgeSeconds float64) {
	if c == nil {
		return
	}
	if oldestPendingAgeSeconds < 0 {
		oldestPendingAgeSeconds = 0
	}
	c.queuePendingTasks.Set(float64(pending))
	c.queueProcessingTasks.Set(float64(processing))
	c.queueRetryWaitTasks.Set(float64(retryWait))
	c.queueOldestPendingAge.Set(oldestPendingAgeSeconds)
}

// WorkerBusyInc increments the gauge of currently busy workers.
func (c *Collector) WorkerBusyInc() {
	if c == nil {
		return
	}
	c.workersBusy.Inc()
}

// WorkerBusyDec decrements the gauge of currently busy workers.
func (c *Collector) WorkerBusyDec() {
	if c == nil {
		return
	}
	c.workersBusy.Dec()
}

// WorkerLeaseRecovered increments the counter of reclaimed expired task leases.
func (c *Collector) WorkerLeaseRecovered() {
	if c == nil {
		return
	}
	c.workerLeaseRecoveries.Inc()
}

type pgStatActivityCollector struct {
	db   *sql.DB
	desc *prometheus.Desc
}

func newPGStatActivityCollector(db *sql.DB) *pgStatActivityCollector {
	return &pgStatActivityCollector{
		db: db,
		desc: prometheus.NewDesc(
			"pg_stat_activity_sessions",
			"Current PostgreSQL client backend sessions in pg_stat_activity grouped by state and wait event.",
			[]string{"state", "wait_event_type", "wait_event"},
			nil,
		),
	}
}

func (p *pgStatActivityCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- p.desc
}

func (p *pgStatActivityCollector) Collect(ch chan<- prometheus.Metric) {
	if p == nil || p.db == nil {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	rows, err := p.db.QueryContext(
		ctx,
		`SELECT
			COALESCE(state, '') AS state,
			COALESCE(wait_event_type, '') AS wait_event_type,
			COALESCE(wait_event, '') AS wait_event,
			COUNT(*)::bigint AS count
		FROM pg_stat_activity
		WHERE datname = current_database()
		  AND pid <> pg_backend_pid()
		  AND backend_type = 'client backend'
		GROUP BY 1, 2, 3`,
	)
	if err != nil {
		return
	}
	defer rows.Close()

	for rows.Next() {
		var state, waitEventType, waitEvent string
		var count int64
		if err := rows.Scan(&state, &waitEventType, &waitEvent, &count); err != nil {
			return
		}
		ch <- prometheus.MustNewConstMetric(
			p.desc,
			prometheus.GaugeValue,
			float64(count),
			state, waitEventType, waitEvent,
		)
	}
}

type redisPoolCollector struct {
	client     *goredis.Client
	hits       *prometheus.Desc
	misses     *prometheus.Desc
	timeouts   *prometheus.Desc
	totalConns *prometheus.Desc
	idleConns  *prometheus.Desc
	staleConns *prometheus.Desc
}

func newRedisPoolCollector(client *goredis.Client) *redisPoolCollector {
	return &redisPoolCollector{
		client: client,
		hits: prometheus.NewDesc(
			"redis_pool_hits_total",
			"Total number of times a free connection was found in the Redis pool.",
			nil, nil,
		),
		misses: prometheus.NewDesc(
			"redis_pool_misses_total",
			"Total number of times a free connection was not found in the Redis pool.",
			nil, nil,
		),
		timeouts: prometheus.NewDesc(
			"redis_pool_timeouts_total",
			"Total number of times a wait timeout occurred waiting for a Redis pool connection.",
			nil, nil,
		),
		totalConns: prometheus.NewDesc(
			"redis_pool_total_connections",
			"Current total number of connections in the Redis pool.",
			nil, nil,
		),
		idleConns: prometheus.NewDesc(
			"redis_pool_idle_connections",
			"Current number of idle connections in the Redis pool.",
			nil, nil,
		),
		staleConns: prometheus.NewDesc(
			"redis_pool_stale_connections_total",
			"Total number of stale connections removed from the Redis pool.",
			nil, nil,
		),
	}
}

func (r *redisPoolCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- r.hits
	ch <- r.misses
	ch <- r.timeouts
	ch <- r.totalConns
	ch <- r.idleConns
	ch <- r.staleConns
}

func (r *redisPoolCollector) Collect(ch chan<- prometheus.Metric) {
	if r == nil || r.client == nil {
		return
	}
	stats := r.client.PoolStats()
	ch <- prometheus.MustNewConstMetric(r.hits, prometheus.CounterValue, float64(stats.Hits))
	ch <- prometheus.MustNewConstMetric(r.misses, prometheus.CounterValue, float64(stats.Misses))
	ch <- prometheus.MustNewConstMetric(r.timeouts, prometheus.CounterValue, float64(stats.Timeouts))
	ch <- prometheus.MustNewConstMetric(r.totalConns, prometheus.GaugeValue, float64(stats.TotalConns))
	ch <- prometheus.MustNewConstMetric(r.idleConns, prometheus.GaugeValue, float64(stats.IdleConns))
	ch <- prometheus.MustNewConstMetric(r.staleConns, prometheus.CounterValue, float64(stats.StaleConns))
}
