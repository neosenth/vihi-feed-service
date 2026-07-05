# vihi-feed-service

Personalized video feed service for the Vihi platform. Provides For You Page (FYP), Following, Nearby, and Trending feeds with ML-powered recommendations.

This binary also serves `search.v1.SearchService` (the former standalone
vihi-search-service, merged 2026-07): unified search, autocomplete, and popular
searches live under `internal/search/` with their own config, interceptor chain,
and Redis key namespace (`SEARCH_REDIS_KEY_PREFIX`, default `search-service`).
Search has no database; it reuses this service's Redis connection and NATS
settings (its account-deletion cleanup consumer keeps the durable
`vihi-search-service-account-deletion`). See the "Embedded search lane" section
of `env.example` for its environment variables.

## Features

- **For You Page (FYP)**: Personalized recommendations based on:
  - Location proximity
  - Content similarity (hashtags, sounds, categories)
  - User engagement patterns
  - Collaborative filtering

- **Following Feed**: Videos from followed creators, ranked by recency and engagement

- **Nearby Feed**: Location-based video discovery using PostGIS

- **Trending Feed**: Time-based trending videos (hourly, daily, weekly)

- **Discovery Feeds**: Category, hashtag, and sound-based feeds

## Architecture

```
vihi-feed-service
├── cmd/server/           # Application entry point
├── internal/
│   ├── config/           # Configuration management
│   ├── handler/          # Connect-RPC handlers
│   ├── service/          # Business logic
│   ├── repository/       # Database operations
│   ├── cache/            # Redis caching layer
│   ├── consumer/         # NATS event consumers
│   ├── models/           # Domain models
│   └── middleware/       # Auth and logging
├── migrations/           # Database migrations
└── pkg/                  # Shared utilities
```

## Prerequisites

- Go 1.23+
- PostgreSQL 16+ with PostGIS extension
- Redis 7+
- NATS (for event consumption)

## Setup

1. Copy environment file:
   ```bash
   cp env.example .env
   ```

2. Update `.env` with your configuration

3. Run database migrations:
   ```bash
   make migrate-up
   ```

4. Start the service:
   ```bash
   make run
   ```

## Config

- Service: `SERVICE_NAME`, `SERVICE_HOST`, `SERVICE_PORT`, `ENVIRONMENT`, `LOG_LEVEL`, `ENABLE_REFLECTION`.
- HTTP server: `SERVICE_READ_TIMEOUT`, `SERVICE_WRITE_TIMEOUT`, `SERVICE_IDLE_TIMEOUT`, `SERVICE_READ_HEADER_TIMEOUT`, `SERVICE_MAX_HEADER_BYTES`.
- Database: `DB_HOST`, `DB_PORT`, `DB_USER`, `DB_PASSWORD`, `DB_NAME`, `DB_SSLMODE`, `DB_MAX_OPEN_CONNS`, `DB_MAX_IDLE_CONNS`, `DB_CONN_MAX_LIFETIME`, `DB_CONN_MAX_IDLE_TIME`.
- Redis (standalone/sentinel): `REDIS_MODE`, `REDIS_ADDR`, `REDIS_SENTINEL_ADDRS`, `REDIS_MASTER_NAME`, `REDIS_PASSWORD`, `REDIS_SENTINEL_PASSWORD`, `REDIS_DB`, `REDIS_POOL_SIZE`, `REDIS_MIN_IDLE_CONNS`, `REDIS_KEY_PREFIX`.
- NATS: `NATS_SERVERS`, `NATS_AUTH_TOKEN`, `NATS_DURABLE`, `NATS_SUBJECT_EVENTS`, `NATS_SUBJECT_VIDEO_LIFECYCLE`.
- Dependencies: `CONTENT_SERVICE_URL`, `CONTENT_SERVICE_TIMEOUT`, `USER_SERVICE_URL`, `USER_SERVICE_TIMEOUT`, `GIG_SERVICE_URL`, `GIG_SERVICE_TIMEOUT`, `INTERACTION_SERVICE_URL`, `INTERACTION_SERVICE_ENABLED`.

## Database

The service uses PostgreSQL with PostGIS for geospatial queries. Required extensions:
- `uuid-ossp` - UUID generation
- `postgis` - Geospatial support

## API Endpoints

### Main Feeds
- `GetForYouFeed` - Personalized FYP
- `GetFollowingFeed` - Videos from followed creators
- `GetNearbyFeed` - Location-based feed
- `GetTrendingFeed` - Trending videos

### Discovery
- `GetCreatorFeed` - Videos from creator

### User Controls
- `UpdateLocation` - Update user location
- `MarkContentSeen` - Track seen content
- `HideVideo` - Hide from feeds
- `NotInterested` - Block content type
- `RefreshFeed` - Force feed refresh

## ML Integration

The service is designed to integrate with:
- **vihi-feed-ml**: Recommendation scoring service
- **vihi-video-ml**: Video feature extraction

When `FEED_ML_ENABLED=true`, the service calls the ML service for advanced recommendations.

## Caching Strategy

- FYP: 2 minute TTL
- Following: 5 minute TTL
- Nearby: 10 minute TTL
- Trending: 15 minute TTL

## Development

```bash
# Run locally
make run

# Run tests
make test

# Build binary
make build

# Build Docker image
make docker-build
```

## License

Proprietary - Neosenth
