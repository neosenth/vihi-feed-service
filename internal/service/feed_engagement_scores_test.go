package service

import (
	"context"
	"net/http"
	"net/http/httptest"
	"regexp"
	"testing"

	"connectrpc.com/connect"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/interactionclient"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/models"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/repository"
	interactionv1 "git.xsenth.com/neosenth/vihi-gen-go/interaction/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/interaction/v1/interactionv1connect"
	sqlmock "github.com/DATA-DOG/go-sqlmock"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
)

func TestEnrichWithEngagementScoresBackfillsMissingProjectionRows(t *testing.T) {
	contentID := uuid.New()

	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	t.Cleanup(func() {
		_ = db.Close()
	})

	sqlxDB := sqlx.NewDb(db, "sqlmock")
	contentScoreRepo := repository.NewContentScoreRepository(sqlxDB)

	rows := sqlmock.NewRows([]string{
		"content_id",
		"view_count",
		"like_count",
		"comment_count",
		"share_count",
		"bookmark_count",
		"engagement_rate",
		"completion_rate",
		"avg_watch_percentage",
		"skip_rate",
		"hourly_views",
		"hourly_engagements",
		"quality_score",
		"latitude",
		"longitude",
		"creator_id",
		"created_at",
		"updated_at",
	})

	mock.ExpectQuery(regexp.QuoteMeta(`
		SELECT content_id, view_count, like_count, comment_count, share_count, bookmark_count,
		       engagement_rate, completion_rate, avg_watch_percentage, skip_rate,
		       hourly_views, hourly_engagements, quality_score,
		       latitude, longitude, creator_id, created_at, updated_at
		FROM content_scores
		WHERE content_id IN (?)
	`)).
		WithArgs(contentID).
		WillReturnRows(rows)

	mock.ExpectExec(regexp.QuoteMeta(`
		INSERT INTO content_scores (content_id, view_count, like_count, comment_count, share_count, bookmark_count)
		VALUES ($1, GREATEST(0, $2), GREATEST(0, $3), GREATEST(0, $4), GREATEST(0, $5), GREATEST(0, $6))
		ON CONFLICT (content_id) DO UPDATE SET
			view_count = GREATEST(0, content_scores.view_count, EXCLUDED.view_count),
			like_count = GREATEST(0, content_scores.like_count, EXCLUDED.like_count),
			comment_count = GREATEST(0, content_scores.comment_count, EXCLUDED.comment_count),
			share_count = GREATEST(0, content_scores.share_count, EXCLUDED.share_count),
			bookmark_count = GREATEST(0, content_scores.bookmark_count, EXCLUDED.bookmark_count),
			updated_at = NOW()
	`)).
		WithArgs(contentID, int64(11), int64(7), int64(5), int64(3), int64(2)).
		WillReturnResult(sqlmock.NewResult(1, 1))

	server := httptest.NewServer(newInternalInteractionMux(
		&fakeInternalInteractionHandler{
			stats: map[string]*interactionv1.ContentEngagementCounts{
				contentID.String(): {
					ViewCount:     11,
					LikeCount:     7,
					CommentCount:  5,
					ShareCount:    3,
					BookmarkCount: 2,
				},
			},
		},
	))
	t.Cleanup(server.Close)

	svc := &FeedService{
		contentScoreRepo:   contentScoreRepo,
		interactionClient:  interactionclient.NewClient(server.URL, server.Client()),
		fallbackContentIDs: make(map[uuid.UUID]struct{}),
	}

	videos := []models.FeedContent{
		{ContentID: contentID.String()},
	}

	svc.enrichWithEngagementScores(context.Background(), videos)

	if videos[0].ViewCount != 11 {
		t.Fatalf("expected view count 11, got %d", videos[0].ViewCount)
	}
	if videos[0].LikeCount != 7 {
		t.Fatalf("expected like count 7, got %d", videos[0].LikeCount)
	}
	if videos[0].CommentCount != 5 {
		t.Fatalf("expected comment count 5, got %d", videos[0].CommentCount)
	}
	if videos[0].ShareCount != 3 {
		t.Fatalf("expected share count 3, got %d", videos[0].ShareCount)
	}
	if videos[0].BookmarkCount != 2 {
		t.Fatalf("expected bookmark count 2, got %d", videos[0].BookmarkCount)
	}
	if _, ok := svc.fallbackContentIDs[contentID]; !ok {
		t.Fatalf("expected content %s to be queued for projection reconciliation", contentID)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet sql expectations: %v", err)
	}
}

func TestEnrichWithEngagementScoresFallsBackWhenProjectionQueryFails(t *testing.T) {
	contentID := uuid.New()

	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	t.Cleanup(func() {
		_ = db.Close()
	})

	sqlxDB := sqlx.NewDb(db, "sqlmock")
	contentScoreRepo := repository.NewContentScoreRepository(sqlxDB)

	mock.ExpectQuery(regexp.QuoteMeta(`
		SELECT content_id, view_count, like_count, comment_count, share_count, bookmark_count,
		       engagement_rate, completion_rate, avg_watch_percentage, skip_rate,
		       hourly_views, hourly_engagements, quality_score,
		       latitude, longitude, creator_id, created_at, updated_at
		FROM content_scores
		WHERE content_id IN (?)
	`)).
		WithArgs(contentID).
		WillReturnError(assertiveQueryError("scan failed"))

	mock.ExpectExec(regexp.QuoteMeta(`
		INSERT INTO content_scores (content_id, view_count, like_count, comment_count, share_count, bookmark_count)
		VALUES ($1, GREATEST(0, $2), GREATEST(0, $3), GREATEST(0, $4), GREATEST(0, $5), GREATEST(0, $6))
		ON CONFLICT (content_id) DO UPDATE SET
			view_count = GREATEST(0, content_scores.view_count, EXCLUDED.view_count),
			like_count = GREATEST(0, content_scores.like_count, EXCLUDED.like_count),
			comment_count = GREATEST(0, content_scores.comment_count, EXCLUDED.comment_count),
			share_count = GREATEST(0, content_scores.share_count, EXCLUDED.share_count),
			bookmark_count = GREATEST(0, content_scores.bookmark_count, EXCLUDED.bookmark_count),
			updated_at = NOW()
	`)).
		WithArgs(contentID, int64(9), int64(4), int64(2), int64(1), int64(0)).
		WillReturnResult(sqlmock.NewResult(1, 1))

	server := httptest.NewServer(newInternalInteractionMux(
		&fakeInternalInteractionHandler{
			stats: map[string]*interactionv1.ContentEngagementCounts{
				contentID.String(): {
					ViewCount:     9,
					LikeCount:     4,
					CommentCount:  2,
					ShareCount:    1,
					BookmarkCount: 0,
				},
			},
		},
	))
	t.Cleanup(server.Close)

	svc := &FeedService{
		contentScoreRepo:   contentScoreRepo,
		interactionClient:  interactionclient.NewClient(server.URL, server.Client()),
		fallbackContentIDs: make(map[uuid.UUID]struct{}),
	}

	videos := []models.FeedContent{
		{ContentID: contentID.String()},
	}

	svc.enrichWithEngagementScores(context.Background(), videos)

	if videos[0].ViewCount != 9 {
		t.Fatalf("expected view count 9, got %d", videos[0].ViewCount)
	}
	if videos[0].LikeCount != 4 {
		t.Fatalf("expected like count 4, got %d", videos[0].LikeCount)
	}
	if videos[0].CommentCount != 2 {
		t.Fatalf("expected comment count 2, got %d", videos[0].CommentCount)
	}
	if videos[0].ShareCount != 1 {
		t.Fatalf("expected share count 1, got %d", videos[0].ShareCount)
	}
	if _, ok := svc.fallbackContentIDs[contentID]; !ok {
		t.Fatalf("expected content %s to be queued for projection reconciliation", contentID)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet sql expectations: %v", err)
	}
}

type assertiveQueryError string

func (e assertiveQueryError) Error() string {
	return string(e)
}

type fakeInternalInteractionHandler struct {
	interactionv1connect.UnimplementedInternalInteractionServiceHandler
	stats map[string]*interactionv1.ContentEngagementCounts
}

func (h *fakeInternalInteractionHandler) BatchGetContentEngagementStats(
	context.Context,
	*connect.Request[interactionv1.BatchGetContentEngagementStatsRequest],
) (*connect.Response[interactionv1.BatchGetContentEngagementStatsResponse], error) {
	return connect.NewResponse(&interactionv1.BatchGetContentEngagementStatsResponse{
		Stats: h.stats,
	}), nil
}

func newInternalInteractionMux(handler interactionv1connect.InternalInteractionServiceHandler) http.Handler {
	path, serviceHandler := interactionv1connect.NewInternalInteractionServiceHandler(handler)
	mux := http.NewServeMux()
	mux.Handle(path, serviceHandler)
	mux.Handle("/", serviceHandler)
	return mux
}
