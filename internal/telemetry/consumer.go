package telemetry

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// ConsumerMetrics belongs to one worker. Prometheus adds the instance label at scrape time.
type ConsumerMetrics struct {
	CommitInterval     prometheus.Gauge
	MessagesTotal      prometheus.Counter
	ProcessingRetries  prometheus.Counter
	CommitRetries      prometheus.Counter
	ProcessingDuration prometheus.Histogram
	CommitDuration     prometheus.Histogram
}

func NewConsumerMetrics(registry *prometheus.Registry, interval time.Duration) *ConsumerMetrics {
	// Resolve millisecond-scale work while covering the ten-second attempt timeout.
	buckets := []float64{.0001, .00025, .0005, .00075, .001, .0015, .002, .003, .004, .005, .006, .008, .01, .015, .025, .05, .1, .25, .5, 1, 2.5, 5, 10}
	mode := "synchronous"
	if interval > 0 {
		mode = "periodic"
	}
	labels := prometheus.Labels{"mode": mode}
	m := &ConsumerMetrics{
		CommitInterval: prometheus.NewGauge(prometheus.GaugeOpts{
			Name:        "flashcart_consumer_commit_interval_seconds",
			Help:        "Configured Kafka offset commit interval in seconds. Zero means synchronous.",
			ConstLabels: labels,
		}),
		MessagesTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "flashcart_consumer_messages_total",
			Help: "Kafka records successfully processed before offset submission, including replays.",
		}),
		ProcessingRetries: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "flashcart_consumer_processing_retries_total",
			Help: "Additional order processing attempts after a failure.",
		}),
		CommitRetries: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "flashcart_consumer_commit_retries_total",
			Help: "Application retries of CommitMessages after a returned error.",
		}),
		ProcessingDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "flashcart_consumer_processing_duration_seconds",
			Help:    "Time per order processing attempt, including pool acquisition and the database transaction.",
			Buckets: buckets,
		}),
		CommitDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:        "flashcart_consumer_commit_duration_seconds",
			Help:        "Time in CommitMessages. Periodic mode measures queue submission, synchronous mode includes acknowledgment.",
			ConstLabels: labels,
			Buckets:     append([]float64{.00000025, .000001, .000005, .00001, .00005}, buckets...),
		}),
	}
	m.CommitInterval.Set(interval.Seconds())
	registry.MustRegister(m.CommitInterval, m.MessagesTotal, m.ProcessingRetries, m.CommitRetries, m.ProcessingDuration, m.CommitDuration)
	return m
}
