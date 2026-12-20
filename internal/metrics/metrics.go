package metrics

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Collector owns and updates all Prometheus metrics for GoTask.
type Collector struct {
	registry              *prometheus.Registry
	tasksSubmitted        *prometheus.CounterVec
	tasksCompleted        *prometheus.CounterVec
	tasksFailed           *prometheus.CounterVec
	tasksRetried          *prometheus.CounterVec
	taskExecutionDuration *prometheus.HistogramVec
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
		c.queuePendingTasks,
		c.queueProcessingTasks,
		c.queueRetryWaitTasks,
		c.queueOldestPendingAge,
		c.workersBusy,
		c.workerLeaseRecoveries,
	)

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
