package telemetry

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func TestConsumerCommitMetrics(t *testing.T) {
	for _, tc := range []struct {
		interval      time.Duration
		mode, seconds string
	}{
		{0, "synchronous", "0"},
		{100 * time.Millisecond, "periodic", "0.1"},
		{time.Second, "periodic", "1"},
	} {
		t.Run(tc.interval.String(), func(t *testing.T) {
			registry := prometheus.NewRegistry()
			metrics := NewConsumerMetrics(registry, tc.interval)
			metrics.CommitDuration.Observe(.001)
			response := httptest.NewRecorder()
			promhttp.HandlerFor(registry, promhttp.HandlerOpts{}).ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
			label := `{mode="` + tc.mode + `"} `
			for _, sample := range []string{
				"flashcart_consumer_commit_interval_seconds" + label + tc.seconds,
				"flashcart_consumer_commit_duration_seconds_count" + label + "1",
			} {
				if !strings.Contains(response.Body.String(), sample+"\n") {
					t.Errorf("missing metric %s", sample)
				}
			}
		})
	}
}
