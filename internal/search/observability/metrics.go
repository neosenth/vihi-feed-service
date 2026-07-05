package observability

import (
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

var (
	registerOnce sync.Once

	searchRequestsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "search_requests_total",
			Help: "Search and autocomplete requests by procedure and outcome.",
		},
		[]string{"procedure", "outcome"},
	)
	searchRequestDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "search_request_duration_seconds",
			Help:    "Search and autocomplete request duration by procedure and outcome.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"procedure", "outcome"},
	)
	searchRateLimitRejectionsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "search_rate_limit_rejections_total",
			Help: "Rate-limit rejections by procedure.",
		},
		[]string{"procedure"},
	)
	searchRateLimitErrorsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "search_rate_limit_errors_total",
			Help: "Rate-limit backend errors by procedure.",
		},
		[]string{"procedure"},
	)
	searchContentDelegationDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "search_content_delegation_duration_seconds",
			Help:    "Delegated content-search latency to feed-service by outcome.",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"outcome"},
	)
	searchSoftDependencyState = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "search_soft_dependency_healthy",
			Help: "Soft dependency health state where 1 means healthy and 0 means degraded.",
		},
		[]string{"dependency"},
	)
)

func init() {
	registerOnce.Do(func() {
		prometheus.MustRegister(
			searchRequestsTotal,
			searchRequestDuration,
			searchRateLimitRejectionsTotal,
			searchRateLimitErrorsTotal,
			searchContentDelegationDuration,
			searchSoftDependencyState,
		)
	})
}

func RecordRequest(procedure, outcome string, duration time.Duration) {
	procedure = sanitizeLabel(procedure, "unknown")
	outcome = sanitizeLabel(outcome, "unknown")
	searchRequestsTotal.WithLabelValues(procedure, outcome).Inc()
	searchRequestDuration.WithLabelValues(procedure, outcome).Observe(duration.Seconds())
}

func IncRateLimitRejection(procedure string) {
	searchRateLimitRejectionsTotal.WithLabelValues(sanitizeLabel(procedure, "unknown")).Inc()
}

func IncRateLimitError(procedure string) {
	searchRateLimitErrorsTotal.WithLabelValues(sanitizeLabel(procedure, "unknown")).Inc()
}

func RecordContentDelegation(outcome string, duration time.Duration) {
	searchContentDelegationDuration.WithLabelValues(sanitizeLabel(outcome, "unknown")).Observe(duration.Seconds())
}

func SetSoftDependencyHealthy(dependency string, healthy bool) {
	value := 0.0
	if healthy {
		value = 1.0
	}
	searchSoftDependencyState.WithLabelValues(sanitizeLabel(dependency, "unknown")).Set(value)
}

func sanitizeLabel(value, fallback string) string {
	value = strings.TrimSpace(strings.ToLower(value))
	if value == "" {
		return fallback
	}
	replacer := strings.NewReplacer(" ", "_", "-", "_", "/", "_", ".", "_", ":", "_")
	return replacer.Replace(value)
}
