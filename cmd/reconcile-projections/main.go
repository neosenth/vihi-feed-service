package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"git.xsenth.com/neosenth/vihi-feed-service/internal/config"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/interactionclient"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/repository"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/service"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	_ "github.com/lib/pq"
)

func main() {
	var (
		contentIDsRaw = flag.String("content-ids", "", "comma-separated content UUIDs to reconcile")
		limit         = flag.Int("limit", 250, "maximum projection rows to reconcile")
		includeRecent = flag.Bool("include-recent", true, "include recent feed projection rows when capacity remains")
		timeout       = flag.Duration("timeout", 2*time.Minute, "overall reconciliation timeout")
	)
	flag.Parse()

	db, err := sqlx.Connect("postgres", databaseDSNFromEnv())
	if err != nil {
		log.Fatalf("connect feed db: %v", err)
	}
	defer db.Close()

	interactionURL := requiredEnv("INTERACTION_SERVICE_URL")
	interactionTimeout := envDuration("INTERACTION_SERVICE_TIMEOUT", 10*time.Second)
	feedCfg := &config.FeedSettings{
		ProjectionBackfillBatchSize: *limit,
		ProjectionFallbackQueueMax:  5000,
	}

	svc := service.NewFeedService(
		nil,
		nil,
		repository.NewContentScoreRepository(db),
		nil,
		nil,
		interactionclient.NewClient(interactionURL, &http.Client{Timeout: interactionTimeout}),
		true,
		nil,
		nil,
		nil,
		feedCfg,
		nil,
	)

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	filter := service.ProjectionReconcileFilter{
		ContentIDs:    parseUUIDList(*contentIDsRaw),
		Limit:         *limit,
		IncludeRecent: *includeRecent,
		DrainFallback: false,
	}
	result, err := svc.ReconcileProjectionBatch(ctx, filter)
	if err != nil {
		log.Fatalf("reconcile feed projections: %v", err)
	}

	log.Printf(
		"reconciled feed projections selected=%d updated=%d failed=%d",
		result.Selected,
		result.Updated,
		result.Failed,
	)
}

func databaseDSNFromEnv() string {
	return fmt.Sprintf(
		"host=%s port=%d user=%s password=%s dbname=%s sslmode=%s",
		envString("DB_HOST", "localhost"),
		envInt("DB_PORT", 5432),
		requiredEnv("DB_USER"),
		envString("DB_PASSWORD", ""),
		requiredEnv("DB_NAME"),
		envString("DB_SSLMODE", "disable"),
	)
}

func parseUUIDList(raw string) []uuid.UUID {
	parts := strings.Split(strings.TrimSpace(raw), ",")
	out := make([]uuid.UUID, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		parsed, err := uuid.Parse(part)
		if err != nil {
			log.Fatalf("invalid content id %q: %v", part, err)
		}
		out = append(out, parsed)
	}
	return out
}

func requiredEnv(key string) string {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		log.Fatalf("%s is required", key)
	}
	return value
}

func envString(key, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(key)); value != "" {
		return value
	}
	return fallback
}

func envInt(key string, fallback int) int {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		log.Fatalf("invalid %s: %v", key, err)
	}
	return parsed
}

func envDuration(key string, fallback time.Duration) time.Duration {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}
	parsed, err := time.ParseDuration(value)
	if err != nil {
		log.Fatalf("invalid %s: %v", key, err)
	}
	return parsed
}
