package accountdeletion

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/lib/pq"
	"github.com/nats-io/nats.go"
)

const (
	eventTypePurgeRequested   = "vihi.user.account_deletion.purge_requested"
	eventTypeCleanupCompleted = "vihi.user.account_deletion.cleanup_completed"
	serviceName               = "feed"
	userEventsStream          = "USER_CHAT_EVENTS"
)

type Cache interface {
	DeleteFeedDiscoverySettings(ctx context.Context, userID uuid.UUID) error
	DeleteDiscoverHome(ctx context.Context, userID uuid.UUID) error
	DeleteDiscoverSection(ctx context.Context, userID uuid.UUID) error
	InvalidateAllFeedCaches(ctx context.Context) error
}

type Worker struct {
	db      *sqlx.DB
	cache   Cache
	servers []string
	token   string
	subject string
	durable string
	nc      *nats.Conn
	sub     *nats.Subscription
}

func NewWorker(db *sqlx.DB, cache Cache, servers []string, token, subject string) *Worker {
	return &Worker{
		db:      db,
		cache:   cache,
		servers: servers,
		token:   token,
		subject: subject,
		durable: "vihi-feed-service-account-deletion-cleanup",
	}
}

func (w *Worker) Start(ctx context.Context) error {
	if w == nil || w.db == nil || len(w.servers) == 0 || strings.TrimSpace(w.token) == "" || strings.TrimSpace(w.subject) == "" {
		return nil
	}
	nc, err := nats.Connect(strings.Join(w.servers, ","), nats.Token(w.token), nats.Name("vihi-feed-service-account-deletion"))
	if err != nil {
		return fmt.Errorf("connect nats: %w", err)
	}
	js, err := nc.JetStream()
	if err != nil {
		nc.Close()
		return fmt.Errorf("jetstream: %w", err)
	}
	sub, err := js.PullSubscribe(w.subject, w.durable, nats.BindStream(userEventsStream), nats.ManualAck())
	if err != nil {
		nc.Close()
		return fmt.Errorf("subscribe: %w", err)
	}
	w.nc = nc
	w.sub = sub
	go w.run(ctx, js)
	go func() {
		<-ctx.Done()
		w.Stop()
	}()
	return nil
}

func (w *Worker) Stop() {
	if w.sub != nil {
		_ = w.sub.Drain()
	}
	if w.nc != nil {
		w.nc.Close()
	}
}

func (w *Worker) run(ctx context.Context, js nats.JetStreamContext) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		fetchCtx, cancel := context.WithTimeout(ctx, time.Second)
		msgs, err := w.sub.Fetch(1, nats.Context(fetchCtx))
		cancel()
		if err != nil {
			if isIdleFetchError(err) {
				continue
			}
			log.Printf("account deletion fetch failed: %v", err)
			time.Sleep(time.Second)
			continue
		}
		for _, msg := range msgs {
			done := make(chan struct{})
			go keepMessageInProgress(ctx, msg, done)
			err := w.handleMessage(ctx, js, msg)
			close(done)
			if err != nil {
				log.Printf("account deletion feed cleanup failed: %v", err)
				_ = msg.Nak()
				continue
			}
			_ = msg.Ack()
		}
	}
}

func isIdleFetchError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, nats.ErrTimeout) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	errText := strings.ToLower(err.Error())
	return strings.Contains(errText, "timeout") || strings.Contains(errText, "deadline exceeded")
}

func keepMessageInProgress(ctx context.Context, msg *nats.Msg, done <-chan struct{}) {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-done:
			return
		case <-ticker.C:
			_ = msg.InProgress()
		}
	}
}

type cloudEvent struct {
	SpecVersion string          `json:"specversion"`
	Type        string          `json:"type"`
	Source      string          `json:"source"`
	ID          string          `json:"id"`
	Time        time.Time       `json:"time"`
	Data        json.RawMessage `json:"data"`
}

type deletionPayload struct {
	UserID        string `json:"user_id"`
	DeletionJobID string `json:"deletion_job_id"`
}

func (w *Worker) handleMessage(ctx context.Context, js nats.JetStreamContext, msg *nats.Msg) error {
	var envelope cloudEvent
	if err := json.Unmarshal(msg.Data, &envelope); err != nil {
		return fmt.Errorf("unmarshal cloudevent: %w", err)
	}
	if envelope.Type != eventTypePurgeRequested {
		return nil
	}
	var payload deletionPayload
	if err := json.Unmarshal(envelope.Data, &payload); err != nil {
		return fmt.Errorf("unmarshal deletion payload: %w", err)
	}
	userID, err := uuid.Parse(payload.UserID)
	if err != nil {
		return fmt.Errorf("parse user_id: %w", err)
	}
	jobID, err := uuid.Parse(payload.DeletionJobID)
	if err != nil {
		return fmt.Errorf("parse deletion_job_id: %w", err)
	}
	if err := w.cleanupFeed(ctx, userID); err != nil {
		return err
	}
	return publishCleanupCompleted(ctx, js, w.subject, userID, jobID)
}

func (w *Worker) cleanupFeed(ctx context.Context, userID uuid.UUID) error {
	tx, err := w.db.BeginTxx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var contentIDs []uuid.UUID
	if err := tx.SelectContext(ctx, &contentIDs, `SELECT content_id FROM content_scores WHERE creator_id = $1`, userID); err != nil {
		return err
	}
	userDeletes := []string{
		`DELETE FROM user_locations WHERE user_id = $1`,
		`DELETE FROM user_feeds WHERE user_id = $1`,
		`DELETE FROM seen_contents WHERE user_id = $1`,
		`DELETE FROM hidden_content WHERE user_id = $1`,
		`DELETE FROM user_preferences WHERE user_id = $1`,
		`DELETE FROM user_engagement_profiles WHERE user_id = $1`,
		`DELETE FROM feed_impressions WHERE user_id = $1`,
	}
	for _, stmt := range userDeletes {
		if _, err := tx.ExecContext(ctx, stmt, userID); err != nil {
			return err
		}
	}
	if len(contentIDs) > 0 {
		contentIDStrings := make([]string, 0, len(contentIDs))
		for _, contentID := range contentIDs {
			contentIDStrings = append(contentIDStrings, contentID.String())
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM user_feeds WHERE content_id = ANY($1)`, pq.Array(contentIDStrings)); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM seen_contents WHERE content_id = ANY($1)`, pq.Array(contentIDStrings)); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM hidden_content WHERE content_id = ANY($1)`, pq.Array(contentIDStrings)); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM feed_impressions WHERE content_id = ANY($1)`, pq.Array(contentIDs)); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM trending_contents WHERE content_id = ANY($1)`, pq.Array(contentIDs)); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM content_scores WHERE content_id = ANY($1)`, pq.Array(contentIDs)); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	if w.cache != nil {
		_ = w.cache.DeleteFeedDiscoverySettings(ctx, userID)
		_ = w.cache.DeleteDiscoverHome(ctx, userID)
		_ = w.cache.DeleteDiscoverSection(ctx, userID)
		_ = w.cache.InvalidateAllFeedCaches(ctx)
	}
	return nil
}

func publishCleanupCompleted(ctx context.Context, js nats.JetStreamContext, subject string, userID, jobID uuid.UUID) error {
	eventID := uuid.NewString()
	aggregateKey := "account_deletion:" + jobID.String()
	data, err := json.Marshal(map[string]any{
		"event_id":        eventID,
		"aggregate_key":   aggregateKey,
		"user_id":         userID.String(),
		"deletion_job_id": jobID.String(),
		"service_name":    serviceName,
		"completed_at":    time.Now().UTC().Format(time.RFC3339Nano),
	})
	if err != nil {
		return err
	}
	body, err := json.Marshal(cloudEvent{
		SpecVersion: "1.0",
		Type:        eventTypeCleanupCompleted,
		Source:      "/services/feed-service",
		ID:          eventID,
		Time:        time.Now().UTC(),
		Data:        data,
	})
	if err != nil {
		return err
	}
	_, err = js.PublishMsg(&nats.Msg{
		Subject: subject,
		Data:    body,
		Header: nats.Header{
			"X-Message-Key": []string{aggregateKey},
			"Nats-Msg-Id":   []string{eventID},
		},
	}, nats.Context(ctx))
	return err
}
