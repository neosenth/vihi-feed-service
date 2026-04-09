package observability

import (
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

var (
	registerOnce sync.Once

	feedSurfaceRequestsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "feed_surface_requests_total",
			Help: "Total feed/discover/search requests by surface and outcome.",
		},
		[]string{"surface", "outcome"},
	)
	feedSurfaceRequestDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "feed_surface_request_duration_seconds",
			Help:    "Feed/discover/search request duration by surface and outcome.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"surface", "outcome"},
	)
	feedSurfaceCacheTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "feed_surface_cache_total",
			Help: "Cache hit/miss totals by surface and ranker lane.",
		},
		[]string{"surface", "ranker", "result"},
	)
	feedMLRequestsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "feed_ml_requests_total",
			Help: "ML rerank attempts by surface and outcome.",
		},
		[]string{"surface", "outcome"},
	)
	feedMLRequestDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "feed_ml_request_duration_seconds",
			Help:    "ML rerank latency by surface and outcome.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"surface", "outcome"},
	)
	feedMLFallbackTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "feed_ml_fallback_total",
			Help: "Fallback-to-deterministic counts by surface and reason.",
		},
		[]string{"surface", "reason"},
	)
	feedMLCandidateCount = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "feed_ml_candidate_count",
			Help:    "Candidate pool sizes sent to ML by surface.",
			Buckets: []float64{10, 25, 50, 100, 150, 200, 300, 500},
		},
		[]string{"surface"},
	)
	feedMLReturnedCount = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "feed_ml_returned_count",
			Help:    "Number of ML-ranked items returned by surface.",
			Buckets: []float64{10, 25, 50, 100, 150, 200, 300, 500},
		},
		[]string{"surface"},
	)
	feedSurfaceEmptyResultsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "feed_surface_empty_results_total",
			Help: "Empty result responses by surface.",
		},
		[]string{"surface"},
	)
	feedSurfaceLocationStateTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "feed_surface_location_state_total",
			Help: "Viewer location state by surface.",
		},
		[]string{"surface", "state"},
	)
	feedLocationInvalidationTotal = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "feed_location_invalidation_total",
			Help: "Location-driven cache invalidations.",
		},
	)
	feedDiscoverySettingsInvalidationTotal = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "feed_discovery_settings_invalidation_total",
			Help: "Discovery-settings-driven cache invalidations.",
		},
	)
	feedRateLimitRejectionsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "feed_rate_limit_rejections_total",
			Help: "Rate-limit rejections by procedure.",
		},
		[]string{"procedure"},
	)
	feedRateLimitErrorsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "feed_rate_limit_errors_total",
			Help: "Rate-limit backend errors by procedure.",
		},
		[]string{"procedure"},
	)
	feedSoftDependencyState = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "feed_soft_dependency_healthy",
			Help: "Soft dependency health state where 1 means healthy and 0 means degraded.",
		},
		[]string{"dependency"},
	)
)

func init() {
	registerOnce.Do(func() {
		prometheus.MustRegister(
			feedSurfaceRequestsTotal,
			feedSurfaceRequestDuration,
			feedSurfaceCacheTotal,
			feedMLRequestsTotal,
			feedMLRequestDuration,
			feedMLFallbackTotal,
			feedMLCandidateCount,
			feedMLReturnedCount,
			feedSurfaceEmptyResultsTotal,
			feedSurfaceLocationStateTotal,
			feedLocationInvalidationTotal,
			feedDiscoverySettingsInvalidationTotal,
			feedRateLimitRejectionsTotal,
			feedRateLimitErrorsTotal,
			feedSoftDependencyState,
		)
	})
}

func IncMLFallback(surface, reason string) {
	feedMLFallbackTotal.WithLabelValues(
		sanitizeLabel(surface, "unknown"),
		sanitizeLabel(reason, "unknown"),
	).Inc()
}

func RecordSurfaceRequest(surface, outcome string, duration time.Duration) {
	surface = sanitizeLabel(surface, "unknown")
	outcome = sanitizeLabel(outcome, "unknown")
	feedSurfaceRequestsTotal.WithLabelValues(surface, outcome).Inc()
	feedSurfaceRequestDuration.WithLabelValues(surface, outcome).Observe(duration.Seconds())
}

func RecordSurfaceCache(surface, ranker string, hit bool) {
	result := "miss"
	if hit {
		result = "hit"
	}
	feedSurfaceCacheTotal.WithLabelValues(
		sanitizeLabel(surface, "unknown"),
		sanitizeLabel(ranker, "deterministic"),
		result,
	).Inc()
}

func RecordMLRequest(surface, outcome string, duration time.Duration, candidateCount, returnedCount int) {
	surface = sanitizeLabel(surface, "unknown")
	outcome = sanitizeLabel(outcome, "unknown")
	feedMLRequestsTotal.WithLabelValues(surface, outcome).Inc()
	feedMLRequestDuration.WithLabelValues(surface, outcome).Observe(duration.Seconds())
	feedMLCandidateCount.WithLabelValues(surface).Observe(float64(candidateCount))
	feedMLReturnedCount.WithLabelValues(surface).Observe(float64(returnedCount))
}

func IncEmptySurfaceResult(surface string) {
	feedSurfaceEmptyResultsTotal.WithLabelValues(sanitizeLabel(surface, "unknown")).Inc()
}

func RecordLocationState(surface, state string) {
	feedSurfaceLocationStateTotal.WithLabelValues(
		sanitizeLabel(surface, "unknown"),
		sanitizeLabel(state, "unknown"),
	).Inc()
}

func IncLocationInvalidation() {
	feedLocationInvalidationTotal.Inc()
}

func IncDiscoverySettingsInvalidation() {
	feedDiscoverySettingsInvalidationTotal.Inc()
}

func IncRateLimitRejection(procedure string) {
	feedRateLimitRejectionsTotal.WithLabelValues(sanitizeLabel(procedure, "unknown")).Inc()
}

func IncRateLimitError(procedure string) {
	feedRateLimitErrorsTotal.WithLabelValues(sanitizeLabel(procedure, "unknown")).Inc()
}

func SetSoftDependencyHealthy(dependency string, healthy bool) {
	value := 0.0
	if healthy {
		value = 1.0
	}
	feedSoftDependencyState.WithLabelValues(sanitizeLabel(dependency, "unknown")).Set(value)
}

func sanitizeLabel(value, fallback string) string {
	value = strings.TrimSpace(strings.ToLower(value))
	if value == "" {
		return fallback
	}
	replacer := strings.NewReplacer(" ", "_", "-", "_", "/", "_", ".", "_", ":", "_")
	return replacer.Replace(value)
}
