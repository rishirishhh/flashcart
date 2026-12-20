package telemetry

import "github.com/prometheus/client_golang/prometheus"

// ConsumerMetrics belongs to one worker. Prometheus adds the instance label at scrape time.
type ConsumerMetrics struct {
	MessagesTotal      prometheus.Counter
	ProcessingRetries  prometheus.Counter
	CommitRetries      prometheus.Counter
	ProcessingDuration prometheus.Histogram
	CommitDuration     prometheus.Histogram
}

func NewConsumerMetrics(registry *prometheus.Registry) *ConsumerMetrics {
	// Resolve millisecond-scale work while covering the ten-second attempt timeout.
	buckets := []float64{.0001, .00025, .0005, .00075, .001, .0015, .002, .003, .004, .005, .006, .008, .01, .015, .025, .05, .1, .25, .5, 1, 2.5, 5, 10}
	m := &ConsumerMetrics{
		MessagesTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "flashcart_consumer_messages_total",
			Help: "Kafka records successfully processed and committed, including replays.",
		}),
		ProcessingRetries: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "flashcart_consumer_processing_retries_total",
			Help: "Additional order processing attempts after a failure.",
		}),
		CommitRetries: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "flashcart_consumer_commit_retries_total",
			Help: "Additional Kafka offset commit attempts after a failure.",
		}),
		ProcessingDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "flashcart_consumer_processing_duration_seconds",
			Help:    "Time per order processing attempt, including pool acquisition and the database transaction.",
			Buckets: buckets,
		}),
		CommitDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "flashcart_consumer_commit_duration_seconds",
			Help:    "Time per synchronous Kafka offset commit attempt.",
			Buckets: buckets,
		}),
	}
	registry.MustRegister(m.MessagesTotal, m.ProcessingRetries, m.CommitRetries, m.ProcessingDuration, m.CommitDuration)
	return m
}
