package config

import (
	"testing"
	"time"
)

func TestValidateRequiresExplicitFeedDependenciesInCluster(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "10.0.0.1")
	t.Setenv("CONTENT_SERVICE_URL", "")
	t.Setenv("USER_SERVICE_URL", "")
	t.Setenv("INTERACTION_SERVICE_URL", "")
	t.Setenv("NATS_SUBJECT_EVENTS", "")
	t.Setenv("NATS_SUBJECT_VIDEO_LIFECYCLE", "")
	t.Setenv("NATS_SUBJECT_CONTENT_EVENTS", "")
	t.Setenv("NATS_SUBJECT_USER_EVENTS", "")
	t.Setenv("NATS_DURABLE", "")

	cfg := &Config{
		Service: ServiceConfig{
			Port:           8007,
			MaxHeaderBytes: 1 << 20,
		},
		Database: DatabaseConfig{
			Host:     "db",
			User:     "user",
			Password: "secret",
			Database: "vihi_feed_db",
		},
		Redis: RedisConfig{Mode: "standalone", Addr: "redis:6379"},
		NATS: NATSConfig{
			Servers:               []string{"nats://nats:4222"},
			AuthToken:             "token",
			Durable:               "feed-service-group",
			SubjectEvents:         "vihi.interaction.engagement.events.v1",
			SubjectVideoLifecycle: "vihi.video.lifecycle.events.v1",
			SubjectContentEvents:  "vihi.content.events.v1",
			SubjectUserEvents:     "vihi.user.events.v1",
		},
		Content:     ContentServiceConfig{ServiceURL: "http://localhost:8016", Timeout: 5 * time.Second},
		User:        UserServiceConfig{ServiceURL: "http://localhost:8001", Timeout: 5 * time.Second},
		Interaction: InteractionConfig{ServiceURL: "http://localhost:8003", Enabled: true},
		Feed:        FeedSettings{ProjectionFallbackQueueMax: 500},
	}

	if err := cfg.Validate(); err == nil {
		t.Fatal("expected validation error when feed dependencies are not explicitly configured in Kubernetes")
	}
}

func TestValidateAllowsClusterFeedDependencies(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "10.0.0.1")
	t.Setenv("CONTENT_SERVICE_URL", "http://content-service:8016")
	t.Setenv("USER_SERVICE_URL", "http://user-service:8001")
	t.Setenv("INTERACTION_SERVICE_URL", "http://interaction-service:8003")
	t.Setenv("NATS_SUBJECT_EVENTS", "vihi.interaction.engagement.events.v1")
	t.Setenv("NATS_SUBJECT_VIDEO_LIFECYCLE", "vihi.video.lifecycle.events.v1")
	t.Setenv("NATS_SUBJECT_CONTENT_EVENTS", "vihi.content.events.v1")
	t.Setenv("NATS_SUBJECT_USER_EVENTS", "vihi.user.events.v1")
	t.Setenv("NATS_DURABLE", "feed-service-group")

	cfg := &Config{
		Service: ServiceConfig{
			Port:           8007,
			MaxHeaderBytes: 1 << 20,
		},
		Database: DatabaseConfig{
			Host:     "db",
			User:     "user",
			Password: "secret",
			Database: "vihi_feed_db",
		},
		Redis: RedisConfig{Mode: "standalone", Addr: "redis:6379"},
		NATS: NATSConfig{
			Servers:               []string{"nats://nats:4222"},
			AuthToken:             "token",
			Durable:               "feed-service-group",
			SubjectEvents:         "vihi.interaction.engagement.events.v1",
			SubjectVideoLifecycle: "vihi.video.lifecycle.events.v1",
			SubjectContentEvents:  "vihi.content.events.v1",
			SubjectUserEvents:     "vihi.user.events.v1",
		},
		Content:     ContentServiceConfig{ServiceURL: "http://content-service:8016", Timeout: 5 * time.Second},
		User:        UserServiceConfig{ServiceURL: "http://user-service:8001", Timeout: 5 * time.Second},
		Interaction: InteractionConfig{ServiceURL: "http://interaction-service:8003", Enabled: true},
		Feed:        FeedSettings{ProjectionFallbackQueueMax: 500},
	}

	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected cluster dependencies to validate, got %v", err)
	}
}

func TestFeedMLAddrNormalizesToHTTPURL(t *testing.T) {
	tests := []struct {
		name string
		cfg  FeedMLConfig
		want string
	}{
		{
			name: "kubernetes service host",
			cfg:  FeedMLConfig{Host: "feed-ml", Port: 50051},
			want: "http://feed-ml:50051",
		},
		{
			name: "host and port",
			cfg:  FeedMLConfig{Host: "feed-ml:50051", Port: 50051},
			want: "http://feed-ml:50051",
		},
		{
			name: "http url without port",
			cfg:  FeedMLConfig{Host: "http://feed-ml", Port: 50051},
			want: "http://feed-ml:50051",
		},
		{
			name: "https url with port",
			cfg:  FeedMLConfig{Host: "https://feed-ml.example.com:443", Port: 50051},
			want: "https://feed-ml.example.com:443",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.cfg.Addr(); got != tt.want {
				t.Fatalf("expected %q, got %q", tt.want, got)
			}
		})
	}
}

func TestValidateRejectsLoopbackFeedMLInCluster(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "10.0.0.1")
	t.Setenv("CONTENT_SERVICE_URL", "http://content-service:8016")
	t.Setenv("USER_SERVICE_URL", "http://user-service:8001")
	t.Setenv("INTERACTION_SERVICE_URL", "http://interaction-service:8003")
	t.Setenv("NATS_SUBJECT_EVENTS", "vihi.interaction.engagement.events.v1")
	t.Setenv("NATS_SUBJECT_VIDEO_LIFECYCLE", "vihi.video.lifecycle.events.v1")
	t.Setenv("NATS_SUBJECT_CONTENT_EVENTS", "vihi.content.events.v1")
	t.Setenv("NATS_SUBJECT_USER_EVENTS", "vihi.user.events.v1")
	t.Setenv("NATS_DURABLE", "feed-service-group")

	cfg := validConfigForTest()
	cfg.FeedML = FeedMLConfig{Enabled: true, Host: "localhost", Port: 50051}

	if err := cfg.Validate(); err == nil {
		t.Fatal("expected validation error for loopback Feed ML host in Kubernetes")
	}
}

func TestSelfBaseURLPrefersBindableHost(t *testing.T) {
	tests := []struct {
		name string
		host string
		want string
	}{
		{name: "empty host falls back to loopback", host: "", want: "http://127.0.0.1:8007"},
		{name: "wildcard ipv4 falls back to loopback", host: "0.0.0.0", want: "http://127.0.0.1:8007"},
		{name: "wildcard ipv6 falls back to loopback", host: "::", want: "http://127.0.0.1:8007"},
		{name: "specific ipv4 host is used", host: "10.1.2.3", want: "http://10.1.2.3:8007"},
		{name: "hostname is used", host: "feed-service.local", want: "http://feed-service.local:8007"},
		{name: "specific ipv6 host is bracketed", host: "fd00::1", want: "http://[fd00::1]:8007"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := &Config{Service: ServiceConfig{Host: tt.host, Port: 8007}}
			if got := cfg.SelfBaseURL(); got != tt.want {
				t.Fatalf("expected %q, got %q", tt.want, got)
			}
		})
	}
}

func setMinimalLoadEnv(t *testing.T) {
	t.Helper()
	t.Setenv("DB_USER", "user")
	t.Setenv("DB_PASSWORD", "secret")
	t.Setenv("NATS_AUTH_TOKEN", "token")
	t.Setenv("SEARCH_SERVICE_URL", "")
	t.Setenv("SEARCH_DISCOVER_ENABLED", "")
}

func TestLoadSearchDiscoverEnabledDefaultsTrue(t *testing.T) {
	setMinimalLoadEnv(t)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	if !cfg.Search.DiscoverEnabled {
		t.Fatal("expected SEARCH_DISCOVER_ENABLED to default to true")
	}
	if cfg.Search.ServiceURL != cfg.SelfBaseURL() {
		t.Fatalf("expected search URL to default to self (%s), got %s", cfg.SelfBaseURL(), cfg.Search.ServiceURL)
	}
}

func TestLoadSearchDiscoverEnabledCanBeDisabled(t *testing.T) {
	setMinimalLoadEnv(t)
	t.Setenv("SEARCH_DISCOVER_ENABLED", "false")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	if cfg.Search.DiscoverEnabled {
		t.Fatal("expected SEARCH_DISCOVER_ENABLED=false to disable discover search")
	}
}

func validConfigForTest() *Config {
	return &Config{
		Service: ServiceConfig{
			Port:           8007,
			MaxHeaderBytes: 1 << 20,
		},
		Database: DatabaseConfig{
			Host:     "db",
			User:     "user",
			Password: "secret",
			Database: "vihi_feed_db",
		},
		Redis: RedisConfig{Mode: "standalone", Addr: "redis:6379"},
		NATS: NATSConfig{
			Servers:               []string{"nats://nats:4222"},
			AuthToken:             "token",
			Durable:               "feed-service-group",
			SubjectEvents:         "vihi.interaction.engagement.events.v1",
			SubjectVideoLifecycle: "vihi.video.lifecycle.events.v1",
			SubjectContentEvents:  "vihi.content.events.v1",
			SubjectUserEvents:     "vihi.user.events.v1",
		},
		Content:     ContentServiceConfig{ServiceURL: "http://content-service:8016", Timeout: 5 * time.Second},
		User:        UserServiceConfig{ServiceURL: "http://user-service:8001", Timeout: 5 * time.Second},
		Interaction: InteractionConfig{ServiceURL: "http://interaction-service:8003", Enabled: true},
		Feed:        FeedSettings{ProjectionFallbackQueueMax: 500},
	}
}
