package client

import (
	"time"

	commonv1 "git.xsenth.com/neosenth/vihi-gen-go/common/v1"
	"github.com/google/uuid"
)

// ContentSearchResult represents a content search result flattened from feed-service.
type ContentSearchResult struct {
	ID               uuid.UUID
	ContentID        string
	UserID           uuid.UUID
	Body             *commonv1.LocalizedText
	ThumbnailURL     *string
	ViewCount        int64
	LikeCount        int64
	CommentCount     int64
	ShareCount       int64
	BookmarkCount    int64
	IsLiked          bool
	IsBookmarked     bool
	CreatorUsername  string
	CreatorAvatarURL *string
	PublishedAt      *time.Time
	ContentType      string
	VisibilityState  string
	// DistanceKm is the viewer-relative distance already privacy-gated by
	// feed-service (shouldExposeExactDistance); 0 when not exposable.
	DistanceKm float64
}

// HashtagSearchResult represents a hashtag search result
type HashtagSearchResult struct {
	ID       uuid.UUID
	Name     string
	UseCount int64
}
