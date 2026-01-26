package consumer

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"git.xsenth.com/neosenth/vihi-feed-service/internal/config"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/models"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/repository"
	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
)

// EventsConsumer consumes standardized CloudEvents from Kafka.
// Uses the same pattern as vihi-media-service consumer (stopChan, readMessage with Background timeout).
type EventsConsumer struct {
	reader         *kafka.Reader
	videoScoreRepo *repository.VideoScoreRepository
	feedRepo       *repository.FeedRepository
	cfg            *config.KafkaConfig
	stopChan       chan struct{}
}

// NewEventsConsumer creates a new events consumer
func NewEventsConsumer(
	cfg *config.KafkaConfig,
	videoScoreRepo *repository.VideoScoreRepository,
	feedRepo *repository.FeedRepository,
) *EventsConsumer {
	// Custom dialer optimized for Cilium eBPF and K8s networking (same as media-service)
	dialer := &kafka.Dialer{
		ClientID:  "vihi-feed-service-consumer",
		Timeout:   30 * time.Second,
		KeepAlive: 10 * time.Second, // Send keepalives frequently to keep Cilium CT table warm
		DualStack: true,             // Essential for Cilium's internal pod-to-pod routing
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     cfg.Brokers,
		GroupID:     cfg.ConsumerGroup,
		GroupTopics: []string{cfg.TopicEvents, cfg.TopicVideoLifecycle},
		Dialer:      dialer,

		// MaxWait MUST be lower than the Cilium/L4 idle timeout (same as media-service)
		MaxWait: 500 * time.Millisecond,
		// Ensure internal batching doesn't conflict with network timeouts
		ReadBatchTimeout: 10 * time.Second,
		// Kafka 4.0 group management
		SessionTimeout:    30 * time.Second,
		RebalanceTimeout:  30 * time.Second,
		HeartbeatInterval: 3 * time.Second,
		// Fetching optimizations
		MinBytes: 1,
		MaxBytes: 10e6,
		CommitInterval: 1 * time.Second,

		Logger:      nil,
		ErrorLogger: log.New(log.Writer(), "[kafka-go-error] ", log.LstdFlags),
	})

	return &EventsConsumer{
		reader:         reader,
		videoScoreRepo: videoScoreRepo,
		feedRepo:       feedRepo,
		cfg:            cfg,
		stopChan:       make(chan struct{}),
	}
}

// Start starts consuming messages (same pattern as media-service: no context, goroutine + stopChan)
func (c *EventsConsumer) Start() {
	log.Printf("Starting unified events consumer for topics: %s, %s", c.cfg.TopicEvents, c.cfg.TopicVideoLifecycle)
	go c.consume()
}

// Stop stops the consumer: close stopChan then reader (same order as media-service)
func (c *EventsConsumer) Stop() error {
	close(c.stopChan)
	if err := c.reader.Close(); err != nil {
		return fmt.Errorf("failed to close kafka reader: %w", err)
	}
	log.Printf("Stopping events consumer")
	return nil
}

// consume is the main consumption loop (same structure as media-service)
func (c *EventsConsumer) consume() {
	for {
		select {
		case <-c.stopChan:
			return
		default:
			c.readMessage()
		}
	}
}

// readMessage reads and processes a single message (same approach as media-service: Background timeout, same error handling)
func (c *EventsConsumer) readMessage() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	msg, err := c.reader.FetchMessage(ctx)
	if err != nil {
		if err != context.DeadlineExceeded && err != context.Canceled {
			log.Printf("Failed to fetch message (retrying in 1s): %v", err)
			time.Sleep(time.Second) // Prevent hot loop on connection errors
		}
		return
	}

	if err := c.handleCloudEvent(ctx, msg); err != nil {
		log.Printf("Error handling cloud event: %v", err)
		return
	}

	if err := c.reader.CommitMessages(ctx, msg); err != nil {
		log.Printf("Error committing message: %v", err)
	}
}

func (c *EventsConsumer) handleCloudEvent(ctx context.Context, msg kafka.Message) error {
	var ce models.CloudEventEnvelope
	if err := json.Unmarshal(msg.Value, &ce); err != nil {
		return err
	}

	switch ce.Type {
	case models.EventTypeLikeCreated, models.EventTypeLikeDeleted:
		return c.handleLikeEvent(ctx, ce.Type, ce.Data)
	case models.EventTypeViewStarted, models.EventTypeViewCompleted:
		return c.handleViewEvent(ctx, ce.Data)
	case models.EventTypeCommentCreated, models.EventTypeCommentDeleted:
		return c.handleCommentEvent(ctx, ce.Type, ce.Data)
	case models.EventTypeShareCreated:
		return c.handleShareEvent(ctx, ce.Data)
	case models.EventTypeVideoCreated:
		return c.handleVideoCreatedEvent(ctx, ce.Data)
	default:
		// Silently ignore unknown events
		return nil
	}
}

// Individual event handlers

func (c *EventsConsumer) handleLikeEvent(ctx context.Context, eventType string, data json.RawMessage) error {
	var event struct {
		VideoID string `json:"video_id"`
		IsLiked bool   `json:"is_liked"`
	}
	if err := json.Unmarshal(data, &event); err != nil {
		return err
	}

	videoID, err := uuid.Parse(event.VideoID)
	if err != nil {
		return err
	}

	delta := 1
	if eventType == models.EventTypeLikeDeleted || !event.IsLiked {
		delta = -1
	}

	return c.videoScoreRepo.IncrementLikeCount(ctx, videoID, delta)
}

func (c *EventsConsumer) handleViewEvent(ctx context.Context, data json.RawMessage) error {
	var event struct {
		VideoID string `json:"video_id"`
	}
	if err := json.Unmarshal(data, &event); err != nil {
		return err
	}

	videoID, err := uuid.Parse(event.VideoID)
	if err != nil {
		return err
	}

	return c.videoScoreRepo.IncrementViewCount(ctx, videoID)
}

func (c *EventsConsumer) handleCommentEvent(ctx context.Context, eventType string, data json.RawMessage) error {
	var event struct {
		VideoID string `json:"video_id"`
	}
	if err := json.Unmarshal(data, &event); err != nil {
		return err
	}

	videoID, err := uuid.Parse(event.VideoID)
	if err != nil {
		return err
	}

	delta := 1
	if eventType == models.EventTypeCommentDeleted {
		delta = -1
	}

	return c.videoScoreRepo.IncrementCommentCount(ctx, videoID, delta)
}

func (c *EventsConsumer) handleShareEvent(ctx context.Context, data json.RawMessage) error {
	var event struct {
		VideoID string `json:"video_id"`
	}
	if err := json.Unmarshal(data, &event); err != nil {
		return err
	}

	videoID, err := uuid.Parse(event.VideoID)
	if err != nil {
		return err
	}

	return c.videoScoreRepo.IncrementShareCount(ctx, videoID)
}

func (c *EventsConsumer) handleVideoCreatedEvent(ctx context.Context, data json.RawMessage) error {
	var event struct {
		VideoID   string `json:"video_id"`
		UserID    string `json:"user_id"`
		Timestamp int64  `json:"timestamp"`
	}
	if err := json.Unmarshal(data, &event); err != nil {
		return err
	}

	videoID, err := uuid.Parse(event.VideoID)
	if err != nil {
		return err
	}

	creatorID, err := uuid.Parse(event.UserID)
	if err != nil {
		return err
	}

	// Create initial score record with metadata
	score := &models.VideoScore{
		VideoID:   videoID,
		CreatorID: creatorID,
		CreatedAt: time.Unix(event.Timestamp, 0),
		// Initialize counters
		ViewCount:     0,
		LikeCount:     0,
		CommentCount:  0,
		ShareCount:    0,
		BookmarkCount: 0,
		// Default quality score
		QualityScore: 0.5,
	}

	return c.videoScoreRepo.UpsertVideoScore(ctx, score)
}
