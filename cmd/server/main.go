package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"connectrpc.com/connect"
	"connectrpc.com/grpcreflect"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/accountdeletion"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/cache"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/config"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/consumer"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/contentclient"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/handler"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/interactionclient"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/localizationclient"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/middleware"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/mlclient"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/observability"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/ratelimit"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/repository"
	searchaccountdeletion "git.xsenth.com/neosenth/vihi-feed-service/internal/search/accountdeletion"
	searchaggregator "git.xsenth.com/neosenth/vihi-feed-service/internal/search/aggregator"
	searchcache "git.xsenth.com/neosenth/vihi-feed-service/internal/search/cache"
	searchapiclient "git.xsenth.com/neosenth/vihi-feed-service/internal/search/client"
	searchconfig "git.xsenth.com/neosenth/vihi-feed-service/internal/search/config"
	searchhandler "git.xsenth.com/neosenth/vihi-feed-service/internal/search/handler"
	searchmiddleware "git.xsenth.com/neosenth/vihi-feed-service/internal/search/middleware"
	searchobservability "git.xsenth.com/neosenth/vihi-feed-service/internal/search/observability"
	searchservice "git.xsenth.com/neosenth/vihi-feed-service/internal/search/service"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/searchclient"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/service"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/userclient"
	"git.xsenth.com/neosenth/vihi-gen-go/feed/v1/feedv1connect"
	"git.xsenth.com/neosenth/vihi-gen-go/search/v1/searchv1connect"
	"github.com/jmoiron/sqlx"
	_ "github.com/lib/pq"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
)

func main() {
	log.Println("Starting vihi-feed-service...")

	// Load configuration
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("Failed to load configuration: %v", err)
	}

	log.Printf("Environment: %s", cfg.Service.Environment)

	// Connect to PostgreSQL
	db, err := connectDB(cfg.Database)
	if err != nil {
		log.Fatalf("Failed to connect to database: %v", err)
	}
	defer db.Close()
	log.Println("Connected to PostgreSQL")

	// Connect to Redis
	redisClient := connectRedis(cfg.Redis)
	if redisClient != nil {
		defer redisClient.Close()
	}

	// Verify Redis connection, but keep Redis as a soft dependency for cache and rate limiting.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// Redis health is tracked on both lanes' gauges: the feed gauge
	// (feed_soft_dependency_healthy) and the search lane's gauge
	// (search_soft_dependency_healthy), matching the standalone
	// search-service's startup behavior.
	if redisClient != nil {
		if err := redisClient.Ping(ctx).Err(); err != nil {
			log.Printf("WARNING: Redis unavailable, continuing in degraded mode: %v", err)
			observability.SetSoftDependencyHealthy("redis", false)
			searchobservability.SetSoftDependencyHealthy("redis", false)
		} else {
			log.Println("Connected to Redis")
			observability.SetSoftDependencyHealthy("redis", true)
			searchobservability.SetSoftDependencyHealthy("redis", true)
		}
	}

	// Initialize repositories
	feedRepo := repository.NewFeedRepository(db)
	locationRepo := repository.NewLocationRepository(db)
	contentScoreRepo := repository.NewContentScoreRepository(db)

	// Initialize cache
	feedCache := cache.NewFeedCache(redisClient, cfg.Redis.KeyPrefix)

	// Initialize ML client
	mlClient := mlclient.NewClient(&cfg.FeedML)

	// Initialize interaction client for is_liked / is_bookmarked
	var interactionClient *interactionclient.Client
	if cfg.Interaction.Enabled && cfg.Interaction.ServiceURL != "" {
		interactionClient = interactionclient.NewClient(cfg.Interaction.ServiceURL, nil)
		log.Println("Interaction service enabled for feed enrichment")
	}

	var contentClient *contentclient.Client
	if cfg.Content.ServiceURL != "" {
		contentClient = contentclient.NewClient(cfg.Content.ServiceURL, cfg.Content.Timeout)
		log.Println("Content service (InternalContentService) enabled for feed identity and discovery")
	}

	// Initialize consumers (same pattern as vihi-video-worker: Start() no arg, defer Stop())
	eventsConsumer := consumer.NewEventsConsumer(&cfg.NATS, contentScoreRepo, contentClient, feedRepo, feedCache)
	eventsConsumer.Start()
	defer eventsConsumer.Stop()
	deletionWorkerCtx, deletionWorkerCancel := context.WithCancel(context.Background())
	defer deletionWorkerCancel()
	deletionWorker := accountdeletion.NewWorker(db, feedCache, cfg.NATS.Servers, cfg.NATS.AuthToken, cfg.NATS.SubjectUserEvents)
	if err := deletionWorker.Start(deletionWorkerCtx); err != nil {
		log.Printf("Account deletion worker disabled: %v", err)
	} else {
		defer deletionWorker.Stop()
		log.Println("Account deletion worker started")
	}

	// Initialize user client for following feed (InternalUserService.GetFollowing)
	var feedUserClient *userclient.Client
	if cfg.User.ServiceURL != "" {
		feedUserClient = userclient.NewClient(cfg.User.ServiceURL, cfg.User.Timeout)
		log.Println("User service (InternalUserService) enabled for following feed")
	}

	// Discover trending searches loop back into the embedded search lane by
	// default (SEARCH_SERVICE_URL defaults to this binary's own base URL).
	// SEARCH_DISCOVER_ENABLED=false disables the lane's client entirely;
	// Discover then omits trending search queries.
	var discoverSearchClient *searchclient.Client
	if cfg.Search.DiscoverEnabled {
		discoverSearchClient = searchclient.NewClient(cfg.Search.ServiceURL, cfg.Search.Timeout)
		log.Printf("Search service enabled for discover trending searches (url=%s)", cfg.Search.ServiceURL)
	} else {
		log.Println("Discover trending searches disabled (SEARCH_DISCOVER_ENABLED=false)")
	}

	var localizationClient *localizationclient.Client
	if cfg.Localization.ServiceURL != "" {
		localizationClient = localizationclient.NewClient(cfg.Localization.ServiceURL, cfg.Localization.Timeout)
		log.Println("Localization service enabled for feed text resolution")
	}

	// Initialize service
	feedService := service.NewFeedService(
		feedRepo,
		locationRepo,
		contentScoreRepo,
		feedCache,
		mlClient,
		interactionClient,
		cfg.Interaction.Enabled,
		contentClient,
		feedUserClient,
		discoverSearchClient,
		&cfg.Feed,
		&cfg.FeedML,
	)
	if cfg.Feed.ProjectionBackfillEnabled {
		backfillCtx, backfillCancel := context.WithCancel(context.Background())
		defer backfillCancel()
		go feedService.RunProjectionBackfill(backfillCtx, cfg.Feed.ProjectionBackfillInterval, cfg.Feed.ProjectionBackfillBatchSize)
		log.Printf(
			"Projection backfill enabled (interval=%s batch_size=%d)",
			cfg.Feed.ProjectionBackfillInterval,
			cfg.Feed.ProjectionBackfillBatchSize,
		)
	}

	// Initialize handler
	feedHandler := handler.NewFeedHandler(feedService, feedUserClient, localizationClient)
	internalFeedHandler := handler.NewInternalFeedServiceHandler(feedService)

	// ---------------------------------------------------------------------
	// Embedded search lane (formerly vihi-search-service).
	// Serves search.v1.SearchService from this binary. Shares the feed
	// Redis client (same endpoint/DB; search keeps its own key prefix) and
	// the feed NATS settings for its account-deletion cleanup consumer.
	// ---------------------------------------------------------------------
	searchCfg, err := searchconfig.Load(cfg.SelfBaseURL())
	if err != nil {
		log.Fatalf("Failed to load search configuration: %v", err)
	}

	searchUserClient := searchapiclient.NewUserClient(searchapiclient.UserClientConfig{
		BaseURL: searchCfg.UserService.URL,
		Timeout: searchCfg.UserService.Timeout,
	})
	// Content/hashtag discovery loops back into this process by default.
	searchFeedClient := searchapiclient.NewFeedClient(searchapiclient.FeedClientConfig{
		BaseURL: searchCfg.FeedService.URL,
		Timeout: searchCfg.FeedService.Timeout,
	})
	searchInteractionClient := searchapiclient.NewInteractionClient(searchapiclient.InteractionClientConfig{
		BaseURL:     searchCfg.InteractionService.URL,
		Timeout:     searchCfg.InteractionService.Timeout,
		ServiceName: searchCfg.Service.ServiceName,
	})
	log.Printf("Search lane clients initialized (feed=%s user=%s interaction=%s)",
		searchCfg.FeedService.URL, searchCfg.UserService.URL, searchCfg.InteractionService.URL)

	var searchResultCache *searchcache.RedisCache
	var searchAutocomplete *searchservice.AutocompleteService
	if redisClient != nil {
		if searchCfg.Cache.Enabled {
			searchResultCache = searchcache.NewRedisCache(redisClient, searchCfg.Redis.KeyPrefix)
		}
		searchAutocomplete = searchservice.NewAutocompleteService(redisClient, searchCfg.Redis.KeyPrefix)
	}

	searchDeletionWorkerCtx, searchDeletionWorkerCancel := context.WithCancel(context.Background())
	defer searchDeletionWorkerCancel()
	searchDeletionWorker := searchaccountdeletion.NewWorker(
		redisClient,
		searchCfg.Redis.KeyPrefix,
		cfg.NATS.Servers,
		cfg.NATS.AuthToken,
		cfg.NATS.SubjectUserEvents,
	)
	if err := searchDeletionWorker.Start(searchDeletionWorkerCtx); err != nil {
		log.Printf("Account deletion search cleanup worker disabled: %v", err)
	} else {
		defer searchDeletionWorker.Stop()
		log.Println("Account deletion search cleanup worker started")
	}

	searchSvc := searchservice.NewSearchService(
		searchUserClient,
		searchFeedClient,
		searchaggregator.NewResultAggregator(searchservice.CalculateSimilarity),
		searchResultCache,
		searchAutocomplete,
		searchservice.NewFuzzyMatcher(),
		searchservice.NewPersonalizer(searchUserClient, searchInteractionClient),
		searchCfg,
	)
	searchHandler := searchhandler.NewSearchHandler(searchSvc)

	// The search lane keeps its own interceptor chain (auth semantics and
	// rate-limit buckets are search-specific).
	searchInterceptors := connect.WithInterceptors(
		searchmiddleware.NewAuthInterceptor(searchCfg),
		searchmiddleware.NewRateLimitInterceptor(searchCfg, ratelimit.NewRedisLimiter(redisClient, searchCfg.Service.RateLimitKeyPrefix)),
	)

	// Create interceptors
	interceptors := connect.WithInterceptors(
		middleware.AuthInterceptor(cfg),
		middleware.NewRateLimitInterceptor(cfg, ratelimit.NewRedisLimiter(redisClient, cfg.RateLimit.KeyPrefix)),
	)

	// Create Connect-RPC service path and handler
	path, connectHandler := feedv1connect.NewFeedServiceHandler(feedHandler, interceptors)
	internalPath, internalConnectHandler := feedv1connect.NewInternalFeedServiceHandler(internalFeedHandler, interceptors)
	searchPath, searchConnectHandler := searchv1connect.NewSearchServiceHandler(searchHandler, searchInterceptors)

	// Register reflection service on gRPC
	reflector := grpcreflect.NewStaticReflector(
		feedv1connect.FeedServiceName,
		feedv1connect.InternalFeedServiceName,
		searchv1connect.SearchServiceName,
	)

	// Create HTTP mux
	mux := http.NewServeMux()
	mux.Handle(path, connectHandler)
	mux.Handle(internalPath, internalConnectHandler)
	mux.Handle(searchPath, searchConnectHandler)

	// Enable reflection if configured
	if cfg.Service.EnableReflection {
		mux.Handle(grpcreflect.NewHandlerV1(reflector))
		mux.Handle(grpcreflect.NewHandlerV1Alpha(reflector))
		log.Println("gRPC reflection enabled")
	}

	// Health check endpoint
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	})
	mux.Handle("/metrics", promhttp.Handler())

	// Ready check endpoint
	mux.HandleFunc("/ready", func(w http.ResponseWriter, r *http.Request) {
		checks := []readinessCheck{
			readyCheck("database", pingReady(r.Context(), db.PingContext)),
		}
		if cfg.RateLimit.Enabled || cfg.Redis.KeyPrefix != "" {
			checks = append(checks, softReadyCheck("redis", func() error {
				if redisClient == nil {
					observability.SetSoftDependencyHealthy("redis", false)
					searchobservability.SetSoftDependencyHealthy("redis", false)
					return fmt.Errorf("redis unavailable; service is running in degraded mode")
				}
				ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
				defer cancel()
				if err := redisClient.Ping(ctx).Err(); err != nil {
					observability.SetSoftDependencyHealthy("redis", false)
					searchobservability.SetSoftDependencyHealthy("redis", false)
					return err
				}
				observability.SetSoftDependencyHealthy("redis", true)
				searchobservability.SetSoftDependencyHealthy("redis", true)
				return nil
			}))
		}
		writeReadiness(w, checks)
	})

	// Create server
	addr := fmt.Sprintf("%s:%d", cfg.Service.Host, cfg.Service.Port)
	server := &http.Server{
		Addr:              addr,
		Handler:           h2c.NewHandler(mux, &http2.Server{}),
		ReadTimeout:       cfg.Service.ReadTimeout,
		WriteTimeout:      cfg.Service.WriteTimeout,
		IdleTimeout:       cfg.Service.IdleTimeout,
		ReadHeaderTimeout: cfg.Service.ReadHeaderTimeout,
		MaxHeaderBytes:    cfg.Service.MaxHeaderBytes,
	}

	// Start server in goroutine
	go func() {
		log.Printf("Server listening on %s", addr)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("Server failed: %v", err)
		}
	}()

	// Wait for interrupt signal
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down service...")
	// Consumer is stopped by defer when main returns (same as vihi-video-worker)

	// Graceful shutdown with timeout
	ctx, cancel = context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := server.Shutdown(ctx); err != nil {
		log.Printf("Server forced to shutdown: %v", err)
	}

	// Start background cleanup
	go func() {
		// Initial cleanup delay
		time.Sleep(1 * time.Minute)
		ctx := context.Background()
		if err := feedRepo.CleanupSeenContent(ctx, cfg.Feed.SeenContentRetentionDays); err != nil {
			log.Printf("Error cleaning up seen content: %v", err)
		}
		// In a real app we might run this periodically with a ticker
	}()

	log.Println("Server stopped")
}

func connectDB(cfg config.DatabaseConfig) (*sqlx.DB, error) {
	db, err := sqlx.Connect("postgres", cfg.DSN())
	if err != nil {
		return nil, fmt.Errorf("failed to connect to database: %w", err)
	}

	db.SetMaxOpenConns(cfg.MaxOpenConns)
	db.SetMaxIdleConns(cfg.MaxIdleConns)
	db.SetConnMaxLifetime(cfg.ConnMaxLifetime)
	db.SetConnMaxIdleTime(cfg.ConnMaxIdleTime)

	// Verify connection
	if err := db.Ping(); err != nil {
		return nil, fmt.Errorf("failed to ping database: %w", err)
	}

	return db, nil
}

type readinessCheck struct {
	Name   string `json:"name"`
	Status string `json:"status"`
	Detail string `json:"detail,omitempty"`
}

type readinessResponse struct {
	Status string           `json:"status"`
	Checks []readinessCheck `json:"checks"`
}

func readyCheck(name string, fn func() error) readinessCheck {
	if err := fn(); err != nil {
		return readinessCheck{Name: name, Status: "fail", Detail: err.Error()}
	}
	return readinessCheck{Name: name, Status: "ok"}
}

func softReadyCheck(name string, fn func() error) readinessCheck {
	if err := fn(); err != nil {
		return readinessCheck{Name: name, Status: "degraded", Detail: err.Error()}
	}
	return readinessCheck{Name: name, Status: "ok"}
}

func pingReady(ctx context.Context, fn func(context.Context) error) func() error {
	return func() error {
		readyCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		return fn(readyCtx)
	}
}

func checkHTTPDependency(ctx context.Context, baseURL string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(baseURL, "/")+"/health", nil)
	if err != nil {
		return err
	}
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected status %d", resp.StatusCode)
	}
	return nil
}

func writeReadiness(w http.ResponseWriter, checks []readinessCheck) {
	status := http.StatusOK
	body := readinessResponse{Status: "ok", Checks: checks}
	for _, check := range checks {
		if check.Status == "fail" {
			status = http.StatusServiceUnavailable
			body.Status = "fail"
			break
		}
		if check.Status == "degraded" && body.Status == "ok" {
			body.Status = "degraded"
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func connectRedis(cfg config.RedisConfig) *redis.Client {
	if cfg.Mode == "sentinel" {
		failoverOpts := &redis.FailoverOptions{
			MasterName:    cfg.MasterName,
			SentinelAddrs: cfg.SentinelAddrs,
			Password:      cfg.Password,
			DB:            cfg.DB,
			PoolSize:      cfg.PoolSize,
			MinIdleConns:  cfg.MinIdleConns,
		}
		if cfg.SentinelPassword != "" {
			failoverOpts.SentinelPassword = cfg.SentinelPassword
		}
		return redis.NewFailoverClient(failoverOpts)
	}

	return redis.NewClient(&redis.Options{
		Addr:         cfg.GetAddr(),
		Password:     cfg.Password,
		DB:           cfg.DB,
		PoolSize:     cfg.PoolSize,
		MinIdleConns: cfg.MinIdleConns,
	})
}
