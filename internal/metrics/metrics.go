package metrics

import "github.com/prometheus/client_golang/prometheus"

type Metrics struct {
	Submitted prometheus.Counter
	Outbox    prometheus.Counter
	Attempts  *prometheus.CounterVec
	Duration  *prometheus.HistogramVec
}

func New() *Metrics {
	return &Metrics{
		Submitted: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "taskqueue", Name: "jobs_submitted_total", Help: "Jobs accepted by the gRPC API.",
		}),
		Outbox: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "taskqueue", Name: "outbox_events_published_total", Help: "Outbox events sent to Redis Streams.",
		}),
		Attempts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "taskqueue", Name: "job_attempts_total", Help: "Job execution attempts by outcome.",
		}, []string{"outcome"}),
		Duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "taskqueue", Name: "job_duration_seconds", Help: "Time spent executing a job attempt.",
			Buckets: prometheus.DefBuckets,
		}, []string{"outcome"}),
	}
}

func (m *Metrics) Register(registry *prometheus.Registry) error {
	collectors := []prometheus.Collector{m.Submitted, m.Outbox, m.Attempts, m.Duration}
	for _, collector := range collectors {
		if err := registry.Register(collector); err != nil {
			return err
		}
	}
	return nil
}
