// Package config holds the configuration for the embedded search lane
// (formerly the standalone vihi-search-service, now served by the
// feed-service binary).
//
// Env-name policy for the merge (v1):
//   - USER_SERVICE_URL / INTERACTION_SERVICE_URL keep their original names
//     (they carry the same values as feed-service's own equivalents; the
//     config structs are namespaced instead of the env vars).
//   - USER_SERVICE_TIMEOUT is namespaced as SEARCH_USER_SERVICE_TIMEOUT
//     (default 5s): feed-service deploys with USER_SERVICE_TIMEOUT=10s while
//     the standalone search-service deployed with 5s, so the shared name
//     would silently change the search lane's timeout on the merged pod.
//     INTERACTION_SERVICE_TIMEOUT stays shared: the feed pod does not set it,
//     so the search default (5s) matches the standalone deployment.
//   - FEED_SERVICE_URL defaults to the merged binary itself (loopback) since
//     content/hashtag search is now served in-process.
//   - Settings that would collide with feed-service values are namespaced:
//     SEARCH_REDIS_KEY_PREFIX, SEARCH_RATE_LIMIT_KEY_PREFIX,
//     SEARCH_SERVICE_NAME (defaults preserve the standalone service's
//     deployed values, so existing Redis keys and rate-limit buckets carry
//     over unchanged).
//   - Server + NATS + Redis-connection settings were dropped: the merged
//     binary reuses feed-service's HTTP server, NATS connection settings and
//     Redis client (same Redis endpoint/DB in deployment; only the key
//     prefix differed).
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// RedisConfig holds the search lane's Redis keyspace settings. The Redis
// connection itself is shared with feed-service; only the key prefix is
// search-specific.
type RedisConfig struct {
	KeyPrefix string
}

type UserServiceConfig struct {
	URL     string
	Timeout time.Duration
}

// FeedServiceConfig points at the FeedService used for content/hashtag
// discovery. In the merged binary this defaults to the process itself.
type FeedServiceConfig struct {
	URL     string
	Timeout time.Duration
}

type InteractionServiceConfig struct {
	URL     string
	Timeout time.Duration
}

type CacheConfig struct {
	UserTTL    time.Duration
	VideoTTL   time.Duration
	HashtagTTL time.Duration
	Enabled    bool
}

type ServiceConfig struct {
	DefaultPageSize            int
	MaxPageSize                int
	MaxQueryLength             int
	DefaultLimit               int
	ServiceName                string              // Identity used for X-Service-Name on outbound internal calls
	PublicEndpoints            map[string]bool     // No auth required
	InternalEndpoints          map[string]bool     // Service-to-service only RPCs
	AdminEndpoints             map[string][]string // Role-based access (procedure -> required roles)
	RateLimitEnabled           bool                // Rate limit Search and SearchAutocomplete
	RateLimitFailOpen          bool                // Allow traffic when limiter backend is unavailable
	TrustProxyHeaders          bool                // Trust gateway-provided proxy headers for rate limiting
	RateLimitKeyPrefix         string              // Redis key prefix for rate limit buckets
	SearchRateLimitRPM         int                 // Requests per minute for Search
	SearchRateLimitBurst       int                 // Burst size for Search
	AutocompleteRateLimitRPM   int                 // Requests per minute for SearchAutocomplete
	AutocompleteRateLimitBurst int                 // Burst size for SearchAutocomplete
}

type Config struct {
	Redis              RedisConfig
	UserService        UserServiceConfig
	FeedService        FeedServiceConfig
	InteractionService InteractionServiceConfig
	Cache              CacheConfig
	Service            ServiceConfig
}

// Load reads the search lane configuration from the environment.
// selfBaseURL is the merged binary's own base URL (e.g. http://127.0.0.1:8007)
// and is used as the FEED_SERVICE_URL default so delegated content/hashtag
// search loops back into this process.
func Load(selfBaseURL string) (*Config, error) {
	cfg := &Config{
		Redis: RedisConfig{
			KeyPrefix: getEnv("SEARCH_REDIS_KEY_PREFIX", "search-service"),
		},
		UserService: UserServiceConfig{
			URL:     getEnv("USER_SERVICE_URL", "http://localhost:8001"),
			Timeout: getEnvAsDuration("SEARCH_USER_SERVICE_TIMEOUT", 5*time.Second),
		},
		FeedService: FeedServiceConfig{
			URL:     getEnv("FEED_SERVICE_URL", selfBaseURL),
			Timeout: getEnvAsDuration("FEED_SERVICE_TIMEOUT", 10*time.Second),
		},
		InteractionService: InteractionServiceConfig{
			URL:     getEnv("INTERACTION_SERVICE_URL", "http://localhost:8003"),
			Timeout: getEnvAsDuration("INTERACTION_SERVICE_TIMEOUT", 5*time.Second),
		},
		Cache: CacheConfig{
			UserTTL:    getEnvAsDuration("CACHE_USER_TTL", 5*time.Minute),
			VideoTTL:   getEnvAsDuration("CACHE_VIDEO_TTL", 2*time.Minute),
			HashtagTTL: getEnvAsDuration("CACHE_HASHTAG_TTL", 10*time.Minute),
			Enabled:    getEnvAsBool("CACHE_ENABLED", true),
		},
		Service: ServiceConfig{
			DefaultPageSize: getEnvAsInt("DEFAULT_PAGE_SIZE", 20),
			MaxPageSize:     getEnvAsInt("MAX_PAGE_SIZE", 100),
			MaxQueryLength:  getEnvAsInt("MAX_QUERY_LENGTH", 100),
			DefaultLimit:    getEnvAsInt("DEFAULT_LIMIT", 20),
			ServiceName:     getEnv("SEARCH_SERVICE_NAME", "search-service"),
			PublicEndpoints: map[string]bool{}, // Search and SearchAutocomplete are protected (auth required)
			InternalEndpoints: map[string]bool{
				// Feed's Discover lane fetches trending searches with only an
				// X-Service-Name header (no user identity), so this RPC must
				// be a service-to-service endpoint. It is not gateway-routed
				// and has no app callers. NOTE: the standalone service never
				// listed it here, so the protected-endpoint fallthrough
				// rejected feed's client with Unauthenticated and Discover
				// trending searches silently degraded to empty — this entry
				// fixes that.
				"/search.v1.SearchService/GetPopularSearches": true,
			},
			AdminEndpoints:             map[string][]string{},
			RateLimitEnabled:           getEnvAsBool("RATE_LIMIT_ENABLED", true),
			RateLimitFailOpen:          getEnvAsBool("RATE_LIMIT_FAIL_OPEN", true),
			TrustProxyHeaders:          getEnvAsBool("RATE_LIMIT_TRUST_PROXY_HEADERS", true),
			RateLimitKeyPrefix:         getEnv("SEARCH_RATE_LIMIT_KEY_PREFIX", "search-service:rate-limit"),
			SearchRateLimitRPM:         getEnvAsInt("SEARCH_RATE_LIMIT_RPM", getEnvAsInt("RATE_LIMIT_RPM", 60)),
			SearchRateLimitBurst:       getEnvAsInt("SEARCH_RATE_LIMIT_BURST", getEnvAsInt("RATE_LIMIT_BURST", 20)),
			AutocompleteRateLimitRPM:   getEnvAsInt("AUTOCOMPLETE_RATE_LIMIT_RPM", 120),
			AutocompleteRateLimitBurst: getEnvAsInt("AUTOCOMPLETE_RATE_LIMIT_BURST", 30),
		},
	}

	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	return cfg, nil
}

func (c *Config) Validate() error {
	if c.Service.RateLimitEnabled {
		if strings.TrimSpace(c.Service.RateLimitKeyPrefix) == "" {
			return fmt.Errorf("SEARCH_RATE_LIMIT_KEY_PREFIX is required when rate limiting is enabled")
		}
		if c.Service.SearchRateLimitRPM <= 0 || c.Service.SearchRateLimitBurst <= 0 {
			return fmt.Errorf("SEARCH_RATE_LIMIT_RPM and SEARCH_RATE_LIMIT_BURST must be > 0")
		}
		if c.Service.AutocompleteRateLimitRPM <= 0 || c.Service.AutocompleteRateLimitBurst <= 0 {
			return fmt.Errorf("AUTOCOMPLETE_RATE_LIMIT_RPM and AUTOCOMPLETE_RATE_LIMIT_BURST must be > 0")
		}
	}
	return nil
}

func getEnv(key, defaultValue string) string {
	if value, exists := os.LookupEnv(key); exists {
		return value
	}
	return defaultValue
}

func getEnvAsInt(key string, defaultValue int) int {
	valStr := getEnv(key, "")
	if valStr == "" {
		return defaultValue
	}
	val, err := strconv.Atoi(valStr)
	if err != nil {
		return defaultValue
	}
	return val
}

func getEnvAsBool(key string, defaultValue bool) bool {
	valStr := getEnv(key, "")
	if valStr == "" {
		return defaultValue
	}
	val, err := strconv.ParseBool(valStr)
	if err != nil {
		return defaultValue
	}
	return val
}

func getEnvAsDuration(key string, defaultValue time.Duration) time.Duration {
	valStr := getEnv(key, "")
	if valStr == "" {
		return defaultValue
	}
	val, err := time.ParseDuration(valStr)
	if err != nil {
		return defaultValue
	}
	return val
}
