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
// Uses two single-topic readers (same as media-service) to avoid kafka-go GroupTopics join-group EOF issues.
type EventsConsumer struct {
	readerEvents   *kafka.Reader
	readerVideo    *kafka.Reader
	videoScoreRepo *repository.VideoScoreRepository
	feedRepo       *repository.FeedRepository
	cfg            *config.KafkaConfig
	stopChan       chan struct{}
}

// newReader creates a reader for one topic with the exact same config as media-service (Topic + GroupID, no GroupTopics).
func newReader(brokers []string, groupID, topic, clientIDSuffix string) *kafka.Reader {
	dialer := &kafka.Dialer{
		ClientID:  "vihi-feed-service-" + clientIDSuffix,
		Timeout:   30 * time.Second,
		KeepAlive: 10 * time.Second,
		DualStack: true,
	}
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers:          brokers,
		GroupID:          groupID,
		Topic:            topic,
		StartOffset:      kafka.LastOffset,
		Dialer:           dialer,
		MaxWait:          500 * time.Millisecond,
		ReadBatchTimeout: 10 * time.Second,
		SessionTimeout:   30 * time.Second,
		RebalanceTimeout: 30 * time.Second,
		HeartbeatInterval: 3 * time.Second,
		MinBytes:         1,
		MaxBytes:         10e6,
		CommitInterval:   1 * time.Second,
		Logger:           nil,
		ErrorLogger:      log.New(log.Writer(), "[kafka-go-error] ", log.LstdFlags),
	})
}

// NewEventsConsumer creates a new events consumer with one reader per topic (media-service pattern).
func NewEventsConsumer(
	cfg *config.KafkaConfig,
	videoScoreRepo *repository.VideoScoreRepository,
	feedRepo *repository.FeedRepository,
) *EventsConsumer {
	// One group per topic so each reader is the only member (same as media-service: one topic, one group).
	return &EventsConsumer{
		readerEvents:   newReader(cfg.Brokers, cfg.ConsumerGroup+"-events", cfg.TopicEvents, "events"),
		readerVideo:    newReader(cfg.Brokers, cfg.ConsumerGroup+"-video-lifecycle", cfg.TopicVideoLifecycle, "video-lifecycle"),
		videoScoreRepo: videoScoreRepo,
		feedRepo:       feedRepo,
		cfg:            cfg,
		stopChan:       make(chan struct{}),
	}
}

// Start starts consuming messages: one goroutine per topic (same pattern as media-service per reader).
func (c *EventsConsumer) Start() {
	log.Printf("Starting unified events consumer for topics: %s, %s", c.cfg.TopicEvents, c.cfg.TopicVideoLifecycle)
	go c.consumeTopic(c.readerEvents, c.cfg.TopicEvents)
	go c.consumeTopic(c.readerVideo, c.cfg.TopicVideoLifecycle)
}

// Stop stops the consumer: close stopChan then both readers (same order as media-service).
func (c *EventsConsumer) Stop() error {
	close(c.stopChan)
	var errs []error
	if err := c.readerEvents.Close(); err != nil {
		errs = append(errs, fmt.Errorf("close events reader: %w", err))
	}
	if err := c.readerVideo.Close(); err != nil {
		errs = append(errs, fmt.Errorf("close video-lifecycle reader: %w", err))
	}
	log.Printf("Stopping events consumer")
	if len(errs) > 0 {
		return errs[0]
	}
	return nil
}

// consumeTopic runs the consume loop for one reader (same structure as media-service consume).
func (c *EventsConsumer) consumeTopic(reader *kafka.Reader, topic string) {
	for {
		select {
		case <-c.stopChan:
			return
		default:
			c.readMessage(reader, topic)
		}
	}
}

// readMessage reads and processes a single message (same approach as media-service: Background timeout, same error handling).
func (c *EventsConsumer) readMessage(reader *kafka.Reader, topic string) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	msg, err := reader.FetchMessage(ctx)
	if err != nil {
		if err != context.DeadlineExceeded && err != context.Canceled {
			log.Printf("Failed to fetch message from %s (retrying in 1s): %v", topic, err)
			time.Sleep(time.Second) // Prevent hot loop on connection errors
		}
		return
	}

	if err := c.handleCloudEvent(ctx, msg); err != nil {
		log.Printf("Error handling cloud event: %v", err)
		return
	}

	if err := reader.CommitMessages(ctx, msg); err != nil {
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
