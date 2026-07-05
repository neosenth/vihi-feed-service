package middleware

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"connectrpc.com/connect"

	"git.xsenth.com/neosenth/vihi-feed-service/internal/ratelimit"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/search/config"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/search/observability"
)

var ErrRateLimitExceeded = errors.New("rate limit exceeded")

type limiter interface {
	Allow(ctx context.Context, key string, rpm, burst int) (bool, error)
}

// Procedures that are rate limited (Search and SearchAutocomplete)
const (
	ProcedureSearch             = "/search.v1.SearchService/Search"
	ProcedureSearchAutocomplete = "/search.v1.SearchService/SearchAutocomplete"
	ProcedureGetPopularSearches = "/search.v1.SearchService/GetPopularSearches"
)

var searchRateLimitWarnState sync.Map

// NewRateLimitInterceptor returns an interceptor that rate limits Search and SearchAutocomplete.
// Uses per-user ID when authenticated, else per client IP.
func NewRateLimitInterceptor(cfg *config.Config, limiter limiter) connect.UnaryInterceptorFunc {
	if cfg == nil || !cfg.Service.RateLimitEnabled || limiter == nil {
		return func(next connect.UnaryFunc) connect.UnaryFunc {
			return next
		}
	}
	return func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			procedure := req.Spec().Procedure
			rpm, burst, ok := rateLimitBudget(cfg, procedure)
			if !ok {
				return next(ctx, req)
			}
			key := rateLimitPrincipal(ctx, req, cfg.Service.TrustProxyHeaders)
			allowed, err := limiter.Allow(ctx, rateLimitRedisKey(procedure, key), rpm, burst)
			if err != nil {
				observability.IncRateLimitError(procedure)
				observability.SetSoftDependencyHealthy("redis", false)
				logRateLimitDegraded(procedure, err)
				if cfg.Service.RateLimitFailOpen {
					return next(ctx, req)
				}
				return nil, connect.NewError(connect.CodeUnavailable, err)
			}
			observability.SetSoftDependencyHealthy("redis", true)
			if !allowed {
				observability.IncRateLimitRejection(procedure)
				return nil, connect.NewError(connect.CodeResourceExhausted, ErrRateLimitExceeded)
			}
			return next(ctx, req)
		}
	}
}

func rateLimitBudget(cfg *config.Config, procedure string) (int, int, bool) {
	switch procedure {
	case ProcedureSearch:
		return cfg.Service.SearchRateLimitRPM, cfg.Service.SearchRateLimitBurst, true
	case ProcedureSearchAutocomplete, ProcedureGetPopularSearches:
		return cfg.Service.AutocompleteRateLimitRPM, cfg.Service.AutocompleteRateLimitBurst, true
	default:
		return 0, 0, false
	}
}

func rateLimitRedisKey(procedure, key string) string {
	procedure = ratelimit.SanitizeKeyComponent(procedure)
	return procedure + ":" + key
}

func logRateLimitDegraded(procedure string, err error) {
	const minInterval = time.Minute

	now := time.Now()
	lastAny, _ := searchRateLimitWarnState.LoadOrStore(procedure, time.Time{})
	last, _ := lastAny.(time.Time)
	if now.Sub(last) < minInterval {
		return
	}
	searchRateLimitWarnState.Store(procedure, now)
	slog.Warn("rate limiter degraded", "procedure", ratelimit.SanitizeKeyComponent(procedure), "fail_open", true, "error", err)
}
