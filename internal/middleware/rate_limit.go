package middleware

import (
	"context"
	"errors"
	"log"
	"sync"
	"time"

	"connectrpc.com/connect"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/config"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/observability"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/ratelimit"
)

var ErrRateLimitExceeded = errors.New("rate limit exceeded")

type limiter interface {
	Allow(ctx context.Context, key string, rpm, burst int) (bool, error)
}

type procedureLimit struct {
	rpm   int
	burst int
}

var feedRateLimitWarnState sync.Map

func NewRateLimitInterceptor(cfg *config.Config, limiter limiter) connect.UnaryInterceptorFunc {
	if cfg == nil || !cfg.RateLimit.Enabled || limiter == nil {
		return func(next connect.UnaryFunc) connect.UnaryFunc { return next }
	}

	return func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			limits, ok := feedProcedureLimit(cfg, req.Spec().Procedure)
			if !ok {
				return next(ctx, req)
			}
			key := rateLimitPrincipal(ctx, req, cfg.RateLimit.TrustProxyHeaders)
			allowed, err := limiter.Allow(ctx, keyForProcedure(req.Spec().Procedure, key), limits.rpm, limits.burst)
			if err != nil {
				observability.IncRateLimitError(req.Spec().Procedure)
				observability.SetSoftDependencyHealthy("redis", false)
				logRateLimitDegraded(req.Spec().Procedure, err)
				if cfg.RateLimit.FailOpen {
					return next(ctx, req)
				}
				return nil, connect.NewError(connect.CodeUnavailable, err)
			}
			observability.SetSoftDependencyHealthy("redis", true)
			if !allowed {
				observability.IncRateLimitRejection(req.Spec().Procedure)
				return nil, connect.NewError(connect.CodeResourceExhausted, ErrRateLimitExceeded)
			}
			return next(ctx, req)
		}
	}
}

func feedProcedureLimit(cfg *config.Config, procedure string) (procedureLimit, bool) {
	switch procedure {
	case "/feed.v1.FeedService/GetForYouFeed",
		"/feed.v1.FeedService/GetFollowingFeed",
		"/feed.v1.FeedService/GetNearbyFeed",
		"/feed.v1.FeedService/GetWatchProsFeed", // guest-public: IP-bounded
		"/feed.v1.FeedService/GetTrendingFeed":
		return procedureLimit{rpm: cfg.RateLimit.FeedRPM, burst: cfg.RateLimit.FeedBurst}, true
	case "/feed.v1.FeedService/GetDiscoverHome",
		"/feed.v1.FeedService/GetDiscoverSection":
		return procedureLimit{rpm: cfg.RateLimit.DiscoverRPM, burst: cfg.RateLimit.DiscoverBurst}, true
	case "/feed.v1.FeedService/UpdateLocation":
		return procedureLimit{rpm: cfg.RateLimit.UpdateLocationRPM, burst: cfg.RateLimit.UpdateLocationBurst}, true
	default:
		return procedureLimit{}, false
	}
}

func keyForProcedure(procedure, principal string) string {
	procedure = ratelimit.SanitizeKeyComponent(procedure)
	return procedure + ":" + principal
}

func logRateLimitDegraded(procedure string, err error) {
	const minInterval = time.Minute

	now := time.Now()
	lastAny, _ := feedRateLimitWarnState.LoadOrStore(procedure, time.Time{})
	last, _ := lastAny.(time.Time)
	if now.Sub(last) < minInterval {
		return
	}
	feedRateLimitWarnState.Store(procedure, now)
	log.Printf("[rate_limit] degraded procedure=%s fail_open=true err=%v", ratelimit.SanitizeKeyComponent(procedure), err)
}
