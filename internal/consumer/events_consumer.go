package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net"
	"strings"
	"sync"
	"time"

	"git.xsenth.com/neosenth/vihi-feed-service/internal/cache"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/config"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/models"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/repository"
	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
)

// topicReader pairs a kafka.Reader with its topic name for logging and lifecycle.
type topicReader struct {
	reader *kafka.Reader
	topic  string
}

// videoScoreUpdater is the minimal counter/projection contract needed by the consumer.
type videoScoreUpdater interface {
	IncrementLikeCount(ctx context.Context, videoID uuid.UUID, delta int) error
	IncrementViewCount(ctx context.Context, videoID uuid.UUID) error
	IncrementCommentCount(ctx context.Context, videoID uuid.UUID, delta int) error
	SetCommentCount(ctx context.Context, videoID uuid.UUID, count int64) error
	IncrementShareCount(ctx context.Context, videoID uuid.UUID, delta int) error
	IncrementBookmarkCount(ctx context.Context, videoID uuid.UUID, delta int) error
	UpsertVideoScore(ctx context.Context, score *models.VideoScore) error
	DeleteVideoProjection(ctx context.Context, videoID uuid.UUID) error
}

// EventsConsumer consumes CloudEvents from Kafka using one reader per topic
// (same pattern as media-service and notification-service) to avoid GroupTopics
// I/O timeouts in K8s/Cilium. Uses kafka-go v0.4.50.
type EventsConsumer struct {
	readers        []topicReader
	videoScoreRepo videoScoreUpdater
	feedRepo       *repository.FeedRepository
	feedCache      *cache.FeedCache
	cfg            *config.KafkaConfig
	stopChan       chan struct{}
	dialer         *kafka.Dialer
	mu             sync.RWMutex
	stopped        bool
}

// NewEventsConsumer creates a new events consumer with one reader per topic.
func NewEventsConsumer(
	cfg *config.KafkaConfig,
	videoScoreRepo *repository.VideoScoreRepository,
	feedRepo *repository.FeedRepository,
	feedCache *cache.FeedCache,
) *EventsConsumer {
	// Dialer optimized for Cilium eBPF and K8s (same as media-service)
	dialer := &kafka.Dialer{
		ClientID:  "vihi-feed-service-consumer",
		Timeout:   30 * time.Second,
		KeepAlive: 10 * time.Second,
		DualStack: true,
	}

	topics := []string{cfg.TopicEvents, cfg.TopicVideoLifecycle}
	c := &EventsConsumer{
		readers:        make([]topicReader, 0, len(topics)),
		videoScoreRepo: videoScoreRepo,
		feedRepo:       feedRepo,
		feedCache:      feedCache,
		cfg:            cfg,
		stopChan:       make(chan struct{}),
		dialer:         dialer,
	}

	for _, topic := range topics {
		c.readers = append(c.readers, topicReader{
			reader: c.newReader(topic),
			topic:  topic,
		})
	}

	return c
}

// Start starts one goroutine per topic reader (same pattern as notification-service).
func (c *EventsConsumer) Start() {
	for i, tr := range c.readers {
		tr := tr
		readerIdx := i
		log.Printf("Starting events consumer for topic: %s", tr.topic)
		go c.consumeTopic(readerIdx, tr.topic)
	}
}

// Stop stops all consumers: close stopChan then close each reader.
func (c *EventsConsumer) Stop() error {
	c.mu.Lock()
	c.stopped = true
	readers := make([]topicReader, len(c.readers))
	copy(readers, c.readers)
	c.mu.Unlock()

	close(c.stopChan)
	for _, tr := range readers {
		if err := tr.reader.Close(); err != nil {
			log.Printf("Error closing kafka reader for topic %s: %v", tr.topic, err)
		}
	}
	log.Printf("Stopped events consumer")
	return nil
}

// consumeTopic is the main loop for one reader (one topic).
func (c *EventsConsumer) consumeTopic(readerIdx int, topic string) {
	resetBackoff := 2 * time.Second

	for {
		select {
		case <-c.stopChan:
			return
		default:
			reader := c.getReader(readerIdx)
			if reader == nil {
				time.Sleep(resetBackoff)
				continue
			}

			shouldReset := c.readMessage(reader, topic)
			if !shouldReset {
				resetBackoff = 2 * time.Second
				continue
			}

			if err := c.resetReader(readerIdx, topic); err != nil {
				log.Printf("Failed to recreate kafka reader for topic %s: %v", topic, err)
			}
			time.Sleep(resetBackoff)
			if resetBackoff < 30*time.Second {
				resetBackoff *= 2
				if resetBackoff > 30*time.Second {
					resetBackoff = 30 * time.Second
				}
			}
		}
	}
}

// readMessage fetches one message, handles it, and commits. Uses a 30s fetch timeout
// to tolerate K8s/Cilium latency; treats I/O timeout and context deadline as retriable.
func (c *EventsConsumer) readMessage(reader *kafka.Reader, topic string) (shouldReset bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	msg, err := reader.FetchMessage(ctx)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			return false
		}
		// I/O timeout and other network errors: log and back off (reader will reconnect)
		if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
			log.Printf("Kafka read timeout on topic %s (retrying in 2s): %v", topic, err)
		} else if shouldRecreateReader(err) {
			log.Printf("Kafka reader entered unhealthy state for topic %s; recreating reader: %v", topic, err)
			return true
		} else {
			log.Printf("Failed to fetch message from %s (retrying in 2s): %v", topic, err)
		}
		time.Sleep(2 * time.Second)
		return false
	}

	if err := c.handleCloudEvent(ctx, msg); err != nil {
		log.Printf("Error handling cloud event from topic %s: %v", msg.Topic, err)
		time.Sleep(500 * time.Millisecond)
		return false
	}

	if err := reader.CommitMessages(ctx, msg); err != nil {
		log.Printf("Error committing message from %s: %v", topic, err)
	}
	return false
}

func (c *EventsConsumer) newReader(topic string) *kafka.Reader {
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers:     c.cfg.Brokers,
		GroupID:     c.cfg.ConsumerGroup,
		Topic:       topic,
		StartOffset: kafka.FirstOffset,
		Dialer:      c.dialer,

		MaxWait:          500 * time.Millisecond,
		ReadBatchTimeout: 10 * time.Second,

		SessionTimeout:    30 * time.Second,
		RebalanceTimeout:  30 * time.Second,
		HeartbeatInterval: 3 * time.Second,

		MinBytes:       1,
		MaxBytes:       10e6,
		CommitInterval: 1 * time.Second,

		Logger:      nil,
		ErrorLogger: log.New(log.Writer(), "[kafka-go-error] ", log.LstdFlags),
	})
}

func (c *EventsConsumer) getReader(readerIdx int) *kafka.Reader {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if readerIdx < 0 || readerIdx >= len(c.readers) {
		return nil
	}
	return c.readers[readerIdx].reader
}

func (c *EventsConsumer) resetReader(readerIdx int, topic string) error {
	newReader := c.newReader(topic)

	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		_ = newReader.Close()
		return errors.New("consumer already stopped")
	}
	if readerIdx < 0 || readerIdx >= len(c.readers) {
		c.mu.Unlock()
		_ = newReader.Close()
		return errors.New("invalid reader index")
	}
	oldReader := c.readers[readerIdx].reader
	c.readers[readerIdx].reader = newReader
	c.mu.Unlock()

	if oldReader != nil {
		if err := oldReader.Close(); err != nil {
			log.Printf("Error closing stale kafka reader for topic %s: %v", topic, err)
		}
	}

	log.Printf("Recreated kafka reader for topic %s", topic)
	return nil
}

func shouldRecreateReader(err error) bool {
	errMsg := strings.ToLower(err.Error())
	return strings.Contains(errMsg, "failed to open connection to :0") ||
		strings.Contains(errMsg, "connect: connection refused") ||
		strings.Contains(errMsg, "not leader for partition") ||
		strings.Contains(errMsg, "unexpected eof") ||
		strings.Contains(errMsg, "failed to dial")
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
	case models.EventTypeShareCreated, models.EventTypeShareDeleted:
		return c.handleShareEvent(ctx, ce.Type, ce.Data)
	case models.EventTypeBookmarkCreated, models.EventTypeBookmarkDeleted:
		return c.handleBookmarkEvent(ctx, ce.Type, ce.Data)
	case models.EventTypeVideoCreated:
		return c.handleVideoCreatedEvent(ctx, ce.Data)
	case models.EventTypeVideoDeleted:
		return c.handleVideoDeletedEvent(ctx, ce.Data)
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
		VideoID      string `json:"video_id"`
		CommentCount *int64 `json:"comment_count,omitempty"`
		CountDelta   *int64 `json:"count_delta,omitempty"`
	}
	if err := json.Unmarshal(data, &event); err != nil {
		return err
	}

	videoID, err := uuid.Parse(event.VideoID)
	if err != nil {
		return err
	}

	if event.CommentCount != nil {
		return c.videoScoreRepo.SetCommentCount(ctx, videoID, *event.CommentCount)
	}
	delta := 1
	if event.CountDelta != nil {
		delta = int(*event.CountDelta)
	} else if eventType == models.EventTypeCommentDeleted {
		delta = -1
	}
	return c.videoScoreRepo.IncrementCommentCount(ctx, videoID, delta)
}

func (c *EventsConsumer) handleShareEvent(ctx context.Context, eventType string, data json.RawMessage) error {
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
	if eventType == models.EventTypeShareDeleted {
		delta = -1
	}
	return c.videoScoreRepo.IncrementShareCount(ctx, videoID, delta)
}

func (c *EventsConsumer) handleBookmarkEvent(ctx context.Context, eventType string, data json.RawMessage) error {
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
	if eventType == models.EventTypeBookmarkDeleted {
		delta = -1
	}
	return c.videoScoreRepo.IncrementBookmarkCount(ctx, videoID, delta)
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

func (c *EventsConsumer) handleVideoDeletedEvent(ctx context.Context, data json.RawMessage) error {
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
	if err := c.feedRepo.DeleteVideoFromFeeds(ctx, videoID); err != nil {
		return err
	}
	if err := c.videoScoreRepo.DeleteVideoProjection(ctx, videoID); err != nil {
		return err
	}
	if c.feedCache != nil {
		if err := c.feedCache.InvalidateTrending(ctx, "", ""); err != nil {
			log.Printf("Failed to invalidate trending cache on video delete %s: %v", videoID, err)
		}
		if err := c.feedCache.InvalidateAllFeedCaches(ctx); err != nil {
			log.Printf("Failed to invalidate feed caches on video delete %s: %v", videoID, err)
		}
	}
	return nil
}
