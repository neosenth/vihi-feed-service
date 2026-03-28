package config

import (
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds all service configuration
type Config struct {
	Service     ServiceConfig
	Database    DatabaseConfig
	Redis       RedisConfig
	NATS        NATSConfig
	FeedML      FeedMLConfig
	Feed        FeedSettings
	Interaction InteractionConfig
	Content     ContentServiceConfig
	User        UserServiceConfig
	Gig         GigServiceConfig
}

// UserServiceConfig holds InternalUserService connection (for GetFollowing - following feed).
type UserServiceConfig struct {
	ServiceURL string
	Timeout    time.Duration
}

// InteractionConfig holds interaction service connection (for
// BatchGetContentInteractionStates).
type InteractionConfig struct {
	ServiceURL string
	Enabled    bool
}

// ContentServiceConfig holds InternalContentService connection.
type ContentServiceConfig struct {
	ServiceURL string
	Timeout    time.Duration
}

// GigServiceConfig holds InternalGigService connection (for BatchGetGigsByVideoIds / gig summary in feed).
type GigServiceConfig struct {
	ServiceURL string
	Timeout    time.Duration
}

// ServiceConfig holds server settings
type ServiceConfig struct {
	Name              string
	Host              string
	Port              int
	Environment       string
	LogLevel          string
	EnableReflection  bool
	ReadTimeout       time.Duration
	WriteTimeout      time.Duration
	IdleTimeout       time.Duration
	ReadHeaderTimeout time.Duration
	MaxHeaderBytes    int
}

// DatabaseConfig holds PostgreSQL settings
type DatabaseConfig struct {
	Host            string
	Port            int
	User            string
	Password        string
	Database        string
	SSLMode         string
	MaxOpenConns    int
	MaxIdleConns    int
	ConnMaxLifetime time.Duration
	ConnMaxIdleTime time.Duration
}

// RedisConfig holds Redis settings
type RedisConfig struct {
	Mode             string
	Addr             string // host:port for standalone
	MasterName       string
	SentinelAddrs    []string
	Password         string
	SentinelPassword string
	DB               int
	PoolSize         int
	MinIdleConns     int
	KeyPrefix        string
}

// NATSConfig holds NATS settings
type NATSConfig struct {
	Servers               []string
	AuthToken             string
	Durable               string
	SubjectEvents         string
	SubjectVideoLifecycle string
	SubjectContentEvents  string
}

// FeedMLConfig holds ML service connection settings
type FeedMLConfig struct {
	Host    string
	Port    int
	Timeout time.Duration
	Enabled bool
}

// FeedSettings holds feed generation settings
type FeedSettings struct {
	// Feed sizes
	FYPSize       int
	FollowingSize int
	NearbySize    int
	TrendingSize  int

	// Cache TTLs
	FYPCacheTTL       time.Duration
	FollowingCacheTTL time.Duration
	NearbyCacheTTL    time.Duration
	TrendingCacheTTL  time.Duration

	// Nearby defaults
	DefaultNearbyRadiusKm float64
	MaxNearbyRadiusKm     float64

	// Seen-content retention
	SeenContentRetentionDays int

	// Scoring weights
	LocationWeight   float64
	EngagementWeight float64
	RecencyWeight    float64
	AffinityWeight   float64

	// Share preview (for InternalFeedService.GetSharePreview)
	ShareLinkBaseURL string // e.g. https://vihi.neosenth.com for app_deep_link

	// Projection reconciliation (content_scores <- interaction source-of-truth).
	ProjectionBackfillEnabled   bool
	ProjectionBackfillInterval  time.Duration
	ProjectionBackfillBatchSize int
	ProjectionFallbackQueueMax  int
}

// Load loads configuration from environment variables
func Load() (*Config, error) {
	cfg := &Config{
		Service: ServiceConfig{
			Name:              getEnvOrDefault("SERVICE_NAME", "vihi-feed-service"),
			Host:              getEnvOrDefault("SERVICE_HOST", "0.0.0.0"),
			Port:              getEnvAsIntOrDefault("SERVICE_PORT", 8007),
			Environment:       getEnvOrDefault("ENVIRONMENT", "development"),
			LogLevel:          getEnvOrDefault("LOG_LEVEL", "info"),
			EnableReflection:  getEnvAsBoolOrDefault("ENABLE_REFLECTION", false),
			ReadTimeout:       getEnvAsDurationOrDefault("SERVICE_READ_TIMEOUT", 30*time.Second),
			WriteTimeout:      getEnvAsDurationOrDefault("SERVICE_WRITE_TIMEOUT", 30*time.Second),
			IdleTimeout:       getEnvAsDurationOrDefault("SERVICE_IDLE_TIMEOUT", 120*time.Second),
			ReadHeaderTimeout: getEnvAsDurationOrDefault("SERVICE_READ_HEADER_TIMEOUT", 10*time.Second),
			MaxHeaderBytes:    getEnvAsIntOrDefault("SERVICE_MAX_HEADER_BYTES", 1<<20),
		},
		Database: DatabaseConfig{
			Host:            getEnvOrDefault("DB_HOST", "localhost"),
			Port:            getEnvAsIntOrDefault("DB_PORT", 5432),
			User:            getEnvOrDefault("DB_USER", ""),
			Password:        getEnvOrDefault("DB_PASSWORD", ""),
			Database:        getEnvOrDefault("DB_NAME", "vihi_feed_db"),
			SSLMode:         getEnvOrDefault("DB_SSLMODE", "disable"),
			MaxOpenConns:    getEnvAsIntOrDefault("DB_MAX_OPEN_CONNS", 25),
			MaxIdleConns:    getEnvAsIntOrDefault("DB_MAX_IDLE_CONNS", 5),
			ConnMaxLifetime: getEnvAsDurationOrDefault("DB_CONN_MAX_LIFETIME", 5*time.Minute),
			ConnMaxIdleTime: getEnvAsDurationOrDefault("DB_CONN_MAX_IDLE_TIME", 2*time.Minute),
		},
		Redis: RedisConfig{
			Mode:             getEnvOrDefault("REDIS_MODE", "standalone"),
			Addr:             getEnvOrDefault("REDIS_ADDR", "localhost:6379"),
			SentinelAddrs:    getEnvSlice("REDIS_SENTINEL_ADDRS", []string{}),
			MasterName:       getEnvOrDefault("REDIS_MASTER_NAME", "mymaster"),
			Password:         getEnvOrDefault("REDIS_PASSWORD", ""),
			SentinelPassword: getEnvOrDefault("REDIS_SENTINEL_PASSWORD", ""),
			DB:               getEnvAsIntOrDefault("REDIS_DB", 0),
			PoolSize:         getEnvAsIntOrDefault("REDIS_POOL_SIZE", 10),
			MinIdleConns:     getEnvAsIntOrDefault("REDIS_MIN_IDLE_CONNS", 2),
			KeyPrefix:        getEnvOrDefault("REDIS_KEY_PREFIX", ""),
		},
		NATS: NATSConfig{
			Servers:               getEnvSlice("NATS_SERVERS", []string{"nats://localhost:4222"}),
			AuthToken:             getEnvOrDefault("NATS_AUTH_TOKEN", ""),
			Durable:               getEnvOrDefault("NATS_DURABLE", "feed-service-group"),
			SubjectEvents:         getEnvOrDefault("NATS_SUBJECT_EVENTS", "vihi.interaction.engagement.events.v1"),
			SubjectVideoLifecycle: getEnvOrDefault("NATS_SUBJECT_VIDEO_LIFECYCLE", "vihi.video.lifecycle.events.v1"),
			SubjectContentEvents:  getEnvOrDefault("NATS_SUBJECT_CONTENT_EVENTS", "vihi.content.events.v1"),
		},
		FeedML: FeedMLConfig{
			Host:    getEnvOrDefault("FEED_ML_HOST", "localhost"),
			Port:    getEnvAsIntOrDefault("FEED_ML_PORT", 50051),
			Timeout: getEnvAsDurationOrDefault("FEED_ML_TIMEOUT", 5*time.Second),
			Enabled: getEnvAsBoolOrDefault("FEED_ML_ENABLED", false),
		},
		Feed: FeedSettings{
			FYPSize:       getEnvAsIntOrDefault("FEED_FYP_SIZE", 50),
			FollowingSize: getEnvAsIntOrDefault("FEED_FOLLOWING_SIZE", 50),
			NearbySize:    getEnvAsIntOrDefault("FEED_NEARBY_SIZE", 50),
			TrendingSize:  getEnvAsIntOrDefault("FEED_TRENDING_SIZE", 100),

			FYPCacheTTL:       getEnvAsDurationOrDefault("FEED_FYP_CACHE_TTL", 2*time.Minute),
			FollowingCacheTTL: getEnvAsDurationOrDefault("FEED_FOLLOWING_CACHE_TTL", 5*time.Minute),
			NearbyCacheTTL:    getEnvAsDurationOrDefault("FEED_NEARBY_CACHE_TTL", 10*time.Minute),
			TrendingCacheTTL:  getEnvAsDurationOrDefault("FEED_TRENDING_CACHE_TTL", 15*time.Minute),

			DefaultNearbyRadiusKm: getEnvAsFloatOrDefault("FEED_DEFAULT_NEARBY_RADIUS_KM", 50.0),
			MaxNearbyRadiusKm:     getEnvAsFloatOrDefault("FEED_MAX_NEARBY_RADIUS_KM", 500.0),

			SeenContentRetentionDays: getEnvAsIntOrDefault("FEED_SEEN_CONTENT_RETENTION_DAYS", 30),

			LocationWeight:   getEnvAsFloatOrDefault("FEED_LOCATION_WEIGHT", 0.25),
			EngagementWeight: getEnvAsFloatOrDefault("FEED_ENGAGEMENT_WEIGHT", 0.25),
			RecencyWeight:    getEnvAsFloatOrDefault("FEED_RECENCY_WEIGHT", 0.25),
			AffinityWeight:   getEnvAsFloatOrDefault("FEED_AFFINITY_WEIGHT", 0.25),

			ShareLinkBaseURL:            getEnvOrDefault("SHARE_LINK_BASE_URL", "https://vihi.neosenth.com"),
			ProjectionBackfillEnabled:   getEnvAsBoolOrDefault("FEED_PROJECTION_BACKFILL_ENABLED", true),
			ProjectionBackfillInterval:  getEnvAsDurationOrDefault("FEED_PROJECTION_BACKFILL_INTERVAL", 10*time.Minute),
			ProjectionBackfillBatchSize: getEnvAsIntOrDefault("FEED_PROJECTION_BACKFILL_BATCH_SIZE", 200),
			ProjectionFallbackQueueMax:  getEnvAsIntOrDefault("FEED_PROJECTION_FALLBACK_QUEUE_MAX", 5000),
		},
		Interaction: InteractionConfig{
			ServiceURL: getEnvOrDefault("INTERACTION_SERVICE_URL", "http://localhost:8003"),
			Enabled:    getEnvAsBoolOrDefault("INTERACTION_SERVICE_ENABLED", true),
		},
		Content: ContentServiceConfig{
			ServiceURL: getEnvOrDefault("CONTENT_SERVICE_URL", "http://localhost:8016"),
			Timeout:    getEnvAsDurationOrDefault("CONTENT_SERVICE_TIMEOUT", 10*time.Second),
		},
		User: UserServiceConfig{
			ServiceURL: getEnvOrDefault("USER_SERVICE_URL", "http://localhost:8001"),
			Timeout:    getEnvAsDurationOrDefault("USER_SERVICE_TIMEOUT", 10*time.Second),
		},
		Gig: GigServiceConfig{
			ServiceURL: getEnvOrDefault("GIG_SERVICE_URL", "http://localhost:8011"),
			Timeout:    getEnvAsDurationOrDefault("GIG_SERVICE_TIMEOUT", 10*time.Second),
		},
	}

	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	return cfg, nil
}

// Validate validates the configuration
func (c *Config) Validate() error {
	if c.Service.Port < 1 || c.Service.Port > 65535 {
		return fmt.Errorf("SERVICE_PORT must be 1-65535")
	}
	if c.Service.MaxHeaderBytes < 1024 {
		return fmt.Errorf("SERVICE_MAX_HEADER_BYTES must be >= 1024")
	}
	if c.Database.Host == "" {
		return fmt.Errorf("database host is required")
	}
	if c.Database.User == "" || c.Database.Password == "" {
		return fmt.Errorf("DB_USER and DB_PASSWORD are required")
	}
	if c.Database.Database == "" {
		return fmt.Errorf("database name is required")
	}
	if c.Redis.Mode == "sentinel" {
		if len(c.Redis.SentinelAddrs) == 0 {
			return fmt.Errorf("REDIS_SENTINEL_ADDRS is required in sentinel mode")
		}
		if c.Redis.MasterName == "" {
			return fmt.Errorf("REDIS_MASTER_NAME is required in sentinel mode")
		}
	}
	if len(c.NATS.Servers) == 0 || strings.TrimSpace(c.NATS.Servers[0]) == "" {
		return fmt.Errorf("NATS_SERVERS is required")
	}
	if strings.TrimSpace(c.NATS.AuthToken) == "" {
		return fmt.Errorf("NATS_AUTH_TOKEN is required")
	}
	if c.NATS.SubjectEvents == "" {
		return fmt.Errorf("NATS_SUBJECT_EVENTS is required")
	}
	if c.NATS.SubjectVideoLifecycle == "" {
		return fmt.Errorf("NATS_SUBJECT_VIDEO_LIFECYCLE is required")
	}
	if c.NATS.Durable == "" {
		return fmt.Errorf("NATS_DURABLE is required")
	}
	if err := validateRequiredSetting("NATS_SUBJECT_EVENTS", c.NATS.SubjectEvents); err != nil {
		return err
	}
	if err := validateRequiredSetting("NATS_SUBJECT_VIDEO_LIFECYCLE", c.NATS.SubjectVideoLifecycle); err != nil {
		return err
	}
	if err := validateRequiredSetting("NATS_SUBJECT_CONTENT_EVENTS", c.NATS.SubjectContentEvents); err != nil {
		return err
	}
	if err := validateRequiredSetting("NATS_DURABLE", c.NATS.Durable); err != nil {
		return err
	}
	if c.Feed.ProjectionFallbackQueueMax < 100 {
		return fmt.Errorf("FEED_PROJECTION_FALLBACK_QUEUE_MAX must be >= 100")
	}
	if err := validateUpstreamServiceURL("CONTENT_SERVICE_URL", c.Content.ServiceURL); err != nil {
		return err
	}
	if err := validateUpstreamServiceURL("USER_SERVICE_URL", c.User.ServiceURL); err != nil {
		return err
	}
	if err := validateUpstreamServiceURL("GIG_SERVICE_URL", c.Gig.ServiceURL); err != nil {
		return err
	}
	if c.Interaction.Enabled {
		if err := validateUpstreamServiceURL("INTERACTION_SERVICE_URL", c.Interaction.ServiceURL); err != nil {
			return err
		}
	}
	return nil
}

// DatabaseDSN returns the PostgreSQL connection string
func (c *DatabaseConfig) DSN() string {
	return fmt.Sprintf(
		"host=%s port=%d user=%s password=%s dbname=%s sslmode=%s",
		c.Host, c.Port, c.User, c.Password, c.Database, c.SSLMode,
	)
}

// RedisAddr returns the Redis address
func (c *RedisConfig) GetAddr() string {
	return c.Addr
}

// FeedMLAddr returns the Feed ML service address
func (c *FeedMLConfig) Addr() string {
	return fmt.Sprintf("%s:%d", c.Host, c.Port)
}

// Helper functions

func getEnvOrDefault(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

func getEnvAsIntOrDefault(key string, defaultValue int) int {
	if value := os.Getenv(key); value != "" {
		if intValue, err := strconv.Atoi(value); err == nil {
			return intValue
		}
	}
	return defaultValue
}

func getEnvAsFloatOrDefault(key string, defaultValue float64) float64 {
	if value := os.Getenv(key); value != "" {
		if floatValue, err := strconv.ParseFloat(value, 64); err == nil {
			return floatValue
		}
	}
	return defaultValue
}

func getEnvAsBoolOrDefault(key string, defaultValue bool) bool {
	if value := os.Getenv(key); value != "" {
		if boolValue, err := strconv.ParseBool(value); err == nil {
			return boolValue
		}
	}
	return defaultValue
}

func getEnvAsDurationOrDefault(key string, defaultValue time.Duration) time.Duration {
	if value := os.Getenv(key); value != "" {
		if duration, err := time.ParseDuration(value); err == nil {
			return duration
		}
	}
	return defaultValue
}

func getEnvSlice(key string, defaultValue []string) []string {
	if value := os.Getenv(key); value != "" {
		parts := strings.Split(value, ",")
		out := make([]string, 0, len(parts))
		for _, p := range parts {
			p = strings.TrimSpace(p)
			if p != "" {
				out = append(out, p)
			}
		}
		if len(out) > 0 {
			return out
		}
	}
	return defaultValue
}

func mustBeValidURL(name, raw string) error {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u == nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("%s must be a valid http/https URL", name)
	}
	return nil
}

func validateRequiredSetting(envKey, value string) error {
	if strings.TrimSpace(value) == "" {
		return fmt.Errorf("%s is required", envKey)
	}
	if _, inCluster := os.LookupEnv("KUBERNETES_SERVICE_HOST"); inCluster {
		if explicit, set := os.LookupEnv(envKey); !set || strings.TrimSpace(explicit) == "" {
			return fmt.Errorf("%s must be explicitly set when running in Kubernetes", envKey)
		}
	}
	return nil
}

func validateUpstreamServiceURL(envKey, raw string) error {
	if err := validateRequiredSetting(envKey, raw); err != nil {
		return err
	}
	if err := mustBeValidURL(envKey, raw); err != nil {
		return err
	}
	parsed, _ := url.Parse(strings.TrimSpace(raw))
	if _, inCluster := os.LookupEnv("KUBERNETES_SERVICE_HOST"); inCluster && parsed != nil && isLoopbackHost(parsed.Hostname()) {
		return fmt.Errorf("%s cannot use a loopback host when running in Kubernetes", envKey)
	}
	return nil
}

func isLoopbackHost(host string) bool {
	trimmed := strings.TrimSpace(host)
	if trimmed == "" {
		return false
	}
	if strings.EqualFold(trimmed, "localhost") {
		return true
	}
	ip := net.ParseIP(trimmed)
	return ip != nil && ip.IsLoopback()
}
