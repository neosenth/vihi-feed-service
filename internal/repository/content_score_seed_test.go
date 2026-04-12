package repository

import (
	"context"
	"regexp"
	"testing"
	"time"

	sqlmock "github.com/DATA-DOG/go-sqlmock"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"

	"git.xsenth.com/neosenth/vihi-feed-service/internal/models"
)

func TestSeedContentProjectionCreatesProjectionWhenMissing(t *testing.T) {
	contentID := uuid.New()
	creatorID := uuid.New()
	createdAt := time.Unix(1_700_000_000, 0).UTC()

	mock, repo := newContentScoreRepositoryTest(t)

	mock.ExpectQuery(regexp.QuoteMeta(`SELECT EXISTS (SELECT 1 FROM content_scores WHERE content_id = $1)`)).
		WithArgs(contentID).
		WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(false))

	mock.ExpectExec(regexp.QuoteMeta(`
		INSERT INTO content_scores (
			content_id, view_count, like_count, comment_count, share_count, bookmark_count,
			quality_score, creator_id, created_at
		) VALUES (
			$1, GREATEST(0, $2), GREATEST(0, $3), GREATEST(0, $4), GREATEST(0, $5), GREATEST(0, $6),
			$7, $8, $9
		)
		ON CONFLICT (content_id) DO UPDATE SET
			creator_id = COALESCE(content_scores.creator_id, EXCLUDED.creator_id),
			created_at = LEAST(content_scores.created_at, EXCLUDED.created_at),
			quality_score = GREATEST(content_scores.quality_score, EXCLUDED.quality_score),
			updated_at = NOW()
	`)).
		WithArgs(contentID, int64(0), int64(0), int64(0), int64(0), int64(0), 0.5, creatorID, createdAt).
		WillReturnResult(sqlmock.NewResult(1, 1))

	outcome, err := repo.SeedContentProjection(context.Background(), &models.ContentScore{
		ContentID:    contentID,
		CreatorID:    creatorID,
		CreatedAt:    createdAt,
		QualityScore: 0.5,
	})
	if err != nil {
		t.Fatalf("SeedContentProjection returned error: %v", err)
	}
	if outcome != ProjectionSeedInserted {
		t.Fatalf("expected outcome %q, got %q", ProjectionSeedInserted, outcome)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet sql expectations: %v", err)
	}
}

func TestSeedContentProjectionPreservesAggregateCountersOnConflict(t *testing.T) {
	contentID := uuid.New()
	creatorID := uuid.New()
	createdAt := time.Unix(1_700_000_000, 0).UTC()

	mock, repo := newContentScoreRepositoryTest(t)

	mock.ExpectQuery(regexp.QuoteMeta(`SELECT EXISTS (SELECT 1 FROM content_scores WHERE content_id = $1)`)).
		WithArgs(contentID).
		WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(true))

	mock.ExpectExec(regexp.QuoteMeta(`
		INSERT INTO content_scores (
			content_id, view_count, like_count, comment_count, share_count, bookmark_count,
			quality_score, creator_id, created_at
		) VALUES (
			$1, GREATEST(0, $2), GREATEST(0, $3), GREATEST(0, $4), GREATEST(0, $5), GREATEST(0, $6),
			$7, $8, $9
		)
		ON CONFLICT (content_id) DO UPDATE SET
			creator_id = COALESCE(content_scores.creator_id, EXCLUDED.creator_id),
			created_at = LEAST(content_scores.created_at, EXCLUDED.created_at),
			quality_score = GREATEST(content_scores.quality_score, EXCLUDED.quality_score),
			updated_at = NOW()
	`)).
		WithArgs(contentID, int64(0), int64(0), int64(0), int64(0), int64(0), 0.5, creatorID, createdAt).
		WillReturnResult(sqlmock.NewResult(0, 1))

	outcome, err := repo.SeedContentProjection(context.Background(), &models.ContentScore{
		ContentID:    contentID,
		CreatorID:    creatorID,
		CreatedAt:    createdAt,
		QualityScore: 0.5,
	})
	if err != nil {
		t.Fatalf("SeedContentProjection returned error: %v", err)
	}
	if outcome != ProjectionSeedUpdatedPreservingCounts {
		t.Fatalf("expected outcome %q, got %q", ProjectionSeedUpdatedPreservingCounts, outcome)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet sql expectations: %v", err)
	}
}

func newContentScoreRepositoryTest(t *testing.T) (sqlmock.Sqlmock, *ContentScoreRepository) {
	t.Helper()

	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	sqlxDB := sqlx.NewDb(db, "sqlmock")
	t.Cleanup(func() {
		_ = sqlxDB.Close()
	})
	return mock, NewContentScoreRepository(sqlxDB)
}
