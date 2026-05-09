package config

import (
	"testing"
	"time"
)

func TestValidateRequiresExplicitFeedDependenciesInCluster(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "10.0.0.1")
	t.Setenv("CONTENT_SERVICE_URL", "")
	t.Setenv("USER_SERVICE_URL", "")
	t.Setenv("GIG_SERVICE_URL", "")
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
		Gig:         GigServiceConfig{ServiceURL: "http://localhost:8011", Timeout: 5 * time.Second},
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
	t.Setenv("GIG_SERVICE_URL", "http://gig-service:8011")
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
		Gig:         GigServiceConfig{ServiceURL: "http://gig-service:8011", Timeout: 5 * time.Second},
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
	t.Setenv("GIG_SERVICE_URL", "http://gig-service:8011")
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
		Gig:         GigServiceConfig{ServiceURL: "http://gig-service:8011", Timeout: 5 * time.Second},
		Interaction: InteractionConfig{ServiceURL: "http://interaction-service:8003", Enabled: true},
		Feed:        FeedSettings{ProjectionFallbackQueueMax: 500},
	}
}
