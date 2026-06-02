package models

import (
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"time"

	"github.com/google/uuid"
	"github.com/pgvector/pgvector-go"
)

// Float32Vector wraps a pgvector embedding and tolerates NULL database values.
type Float32Vector []float32

func (v *Float32Vector) Scan(src interface{}) error {
	if src == nil {
		*v = nil
		return nil
	}

	var parsed pgvector.Vector
	if err := (&parsed).Scan(src); err != nil {
		return err
	}
	*v = append((*v)[:0], parsed.Slice()...)
	return nil
}

func (v Float32Vector) Value() (driver.Value, error) {
	if v == nil {
		return nil, nil
	}
	return pgvector.NewVector([]float32(v)).Value()
}

// UserLocation represents user's current/last known location
type UserLocation struct {
	UserID        uuid.UUID      `db:"user_id"`
	Latitude      float64        `db:"latitude"`
	Longitude     float64        `db:"longitude"`
	City          sql.NullString `db:"city"`
	Country       sql.NullString `db:"country"`
	CountryCode   sql.NullString `db:"country_code"`
	PlaceName     sql.NullString `db:"place_name"`
	AccuracyMeter sql.NullInt32  `db:"accuracy_meters"`
	UpdatedAt     time.Time      `db:"updated_at"`
	CreatedAt     time.Time      `db:"created_at"`
}

// Location represents a geo location
type Location struct {
	Latitude    float64
	Longitude   float64
	City        string
	Country     string
	CountryCode string
	PlaceName   string
	UpdatedAt   time.Time
}

// UserFeed represents a pre-computed feed entry
type UserFeed struct {
	ID         uuid.UUID       `db:"id"`
	UserID     uuid.UUID       `db:"user_id"`
	FeedType   string          `db:"feed_type"`
	ContentID  string          `db:"content_id"`
	Score      float64         `db:"score"`
	Position   int             `db:"position"`
	ReasonType sql.NullString  `db:"reason_type"`
	ReasonData json.RawMessage `db:"reason_data"`
	CreatedAt  time.Time       `db:"created_at"`
	ExpiresAt  sql.NullTime    `db:"expires_at"`
}

// SeenContent tracks content items a user has already seen.
type SeenContent struct {
	UserID          uuid.UUID `db:"user_id"`
	ContentID       string    `db:"content_id"`
	WatchTimeMs     int       `db:"watch_time_ms"`
	WatchPercentage float64   `db:"watch_percentage"`
	SeenAt          time.Time `db:"seen_at"`
}

// HiddenContent represents content user doesn't want to see
type HiddenContent struct {
	ID          uuid.UUID      `db:"id"`
	UserID      uuid.UUID      `db:"user_id"`
	ContentType string         `db:"content_type"`
	ContentID   string         `db:"content_id"`
	Reason      sql.NullString `db:"reason"`
	HiddenAt    time.Time      `db:"hidden_at"`
}

// UserPreference represents user's explicit content preference
type UserPreference struct {
	UserID          uuid.UUID `db:"user_id"`
	Category        string    `db:"category"`
	PreferenceLevel int       `db:"preference_level"`
	UpdatedAt       time.Time `db:"updated_at"`
}

// FeedDiscoverySettings represents user-owned nearby gig discovery preferences.
type FeedDiscoverySettings struct {
	ShowOnlyNearbyGigs bool      `json:"show_only_nearby_gigs"`
	GigRadiusKm        int32     `json:"gig_radius_km"`
	UpdatedAt          time.Time `json:"updated_at,omitempty"`
}

type HashtagSummary struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	UseCount int64  `json:"use_count"`
}

type SearchQuerySummary struct {
	Query    string `json:"query"`
	UseCount int64  `json:"use_count"`
}

type DiscoverHomeNotice struct {
	Type    string `json:"type"`
	Title   string `json:"title"`
	Message string `json:"message"`
}

type DiscoverSection struct {
	Type          string               `json:"type"`
	Title         string               `json:"title"`
	HasMore       bool                 `json:"has_more"`
	FeedItems     []FeedContent        `json:"feed_items,omitempty"`
	Creators      []CreatorSummary     `json:"creators,omitempty"`
	Hashtags      []HashtagSummary     `json:"hashtags,omitempty"`
	SearchQueries []SearchQuerySummary `json:"search_queries,omitempty"`
}

type DiscoverHome struct {
	Sections []DiscoverSection   `json:"sections"`
	Notice   *DiscoverHomeNotice `json:"notice,omitempty"`
}

type DiscoverSectionPage struct {
	Section DiscoverSection     `json:"section"`
	Total   int64               `json:"total"`
	Notice  *DiscoverHomeNotice `json:"notice,omitempty"`
}

// TrendingContent represents a cached trending content item.
type TrendingContent struct {
	ID                 uuid.UUID       `db:"id"`
	ContentID          uuid.UUID       `db:"content_id"`
	Period             string          `db:"period"`
	Region             sql.NullString  `db:"region"`
	Score              float64         `db:"score"`
	Rank               int             `db:"rank"`
	ViewVelocity       sql.NullFloat64 `db:"view_velocity"`
	EngagementVelocity sql.NullFloat64 `db:"engagement_velocity"`
	CalculatedAt       time.Time       `db:"calculated_at"`
}

// ContentScore represents aggregated engagement metrics for a content item.
type ContentScore struct {
	ContentID             uuid.UUID       `db:"content_id"`
	ViewCount             int64           `db:"view_count"`
	LikeCount             int64           `db:"like_count"`
	CommentCount          int64           `db:"comment_count"`
	ShareCount            int64           `db:"share_count"`
	BookmarkCount         int64           `db:"bookmark_count"`
	EngagementRate        float64         `db:"engagement_rate"`
	CompletionRate        float64         `db:"completion_rate"`
	AvgWatchPercentage    float64         `db:"avg_watch_percentage"`
	SkipRate              float64         `db:"skip_rate"`
	HourlyViews           float64         `db:"hourly_views"`
	HourlyEngagements     float64         `db:"hourly_engagements"`
	QualityScore          float64         `db:"quality_score"`
	Latitude              sql.NullFloat64 `db:"latitude"`
	Longitude             sql.NullFloat64 `db:"longitude"`
	PassiveGeoLatitude    sql.NullFloat64 `db:"passive_geo_latitude"`
	PassiveGeoLongitude   sql.NullFloat64 `db:"passive_geo_longitude"`
	PassiveGeoCity        sql.NullString  `db:"passive_geo_city"`
	PassiveGeoCountry     sql.NullString  `db:"passive_geo_country"`
	PassiveGeoCountryCode sql.NullString  `db:"passive_geo_country_code"`
	DistanceKm            sql.NullFloat64 `db:"distance_km"`
	Embedding             Float32Vector   `db:"embedding"`
	CreatorID             uuid.UUID       `db:"creator_id"`
	CreatedAt             time.Time       `db:"created_at"`
	UpdatedAt             time.Time       `db:"updated_at"`
}

// UserEngagementProfile represents aggregated user preferences
type UserEngagementProfile struct {
	UserID                  uuid.UUID       `db:"user_id"`
	CategoryAffinities      json.RawMessage `db:"category_affinities"`
	HashtagAffinities       json.RawMessage `db:"hashtag_affinities"`
	SoundAffinities         json.RawMessage `db:"sound_affinities"`
	CreatorAffinities       json.RawMessage `db:"creator_affinities"`
	AvgWatchTimeSeconds     float64         `db:"avg_watch_time_seconds"`
	AvgSessionLengthMinutes float64         `db:"avg_session_length_minutes"`
	AvgVideosPerSession     float64         `db:"avg_videos_per_session"`
	LikeRate                float64         `db:"like_rate"`
	CommentRate             float64         `db:"comment_rate"`
	ShareRate               float64         `db:"share_rate"`
	TotalWatchTimeMs        int64           `db:"total_watch_time_ms"`
	TotalVideosWatched      int64           `db:"total_videos_watched"`
	TotalLikes              int64           `db:"total_likes"`
	TotalComments           int64           `db:"total_comments"`
	TotalShares             int64           `db:"total_shares"`
	LastActiveAt            sql.NullTime    `db:"last_active_at"`
	CreatedAt               time.Time       `db:"created_at"`
	UpdatedAt               time.Time       `db:"updated_at"`
}

// FeedImpression tracks what was shown to users.
type FeedImpression struct {
	ID          uuid.UUID       `db:"id"`
	UserID      uuid.UUID       `db:"user_id"`
	ContentID   uuid.UUID       `db:"content_id"`
	FeedType    string          `db:"feed_type"`
	Position    int             `db:"position"`
	ReasonType  sql.NullString  `db:"reason_type"`
	Score       sql.NullFloat64 `db:"score"`
	WasViewed   sql.NullBool    `db:"was_viewed"`
	WatchTimeMs sql.NullInt32   `db:"watch_time_ms"`
	WasLiked    sql.NullBool    `db:"was_liked"`
	WasShared   sql.NullBool    `db:"was_shared"`
	SessionID   sql.NullString  `db:"session_id"`
	ShownAt     time.Time       `db:"shown_at"`
}

// FeedContent represents a content-backed feed item in the video-first UI.
// Visibility and HeroMediaStatus are set only for owner view (GetCreatorFeed when viewer == creator).
type FeedContent struct {
	HeroMediaAssetID   uuid.UUID
	ContentID          string
	ContentType        string
	VisibilityState    string
	CreatorID          uuid.UUID
	Creator            *CreatorSummary
	Location           *Location
	RankLocation       *Location `json:"-"`
	DistanceKm         float64
	ViewCount          int64
	LikeCount          int64
	CommentCount       int64
	ShareCount         int64
	BookmarkCount      int64
	IsLiked            bool
	IsBookmarked       bool
	IsFollowingCreator bool
	IsCommented        bool
	Hashtags           []string
	Sound              *SoundInfo
	CreatedAt          time.Time
	PublishedAt        time.Time
	FeedReason         *FeedReason
	// Owner-only: visibility (e.g. "public", "private") and video_status (e.g. "VIDEO_STATUS_PROCESSING", "VIDEO_STATUS_READY")
	Visibility      string
	HeroMediaStatus string
	// Enriched: hero media URLs + localized body from content-service.
	HeroMediaSummary *HeroMediaSummary

	// Gig content: set when InternalGigService.BatchGetGigsByContentIds returns
	// a gig for this content item.
	GigSummary *GigSummary
}

// GigSummary is the feed view of a gig (from gig-service); used when
// FeedContent is a gig post.
type GigSummary struct {
	GigID          string
	Title          string
	EstimatedPrice int64
	AcceptedPrice  int64
	Currency       string
	GigStatus      string
	QuoteCount     int32
	GigType        string
	LocationName   string
	Urgency        string
	HasQuote       bool
	MyQuoteID      string
	CanQuote       bool
}

// HeroMediaSummary holds playback URLs and body text for feed display.
type HeroMediaSummary struct {
	HlsUrl       string
	ThumbnailUrl string
	Body         string
	BodyLocale   string
}

// CreatorSummary represents compact creator info
type CreatorSummary struct {
	ID            uuid.UUID
	Username      string
	DisplayName   string
	AvatarURL     string
	IsFollowing   bool
	FollowsViewer bool
}

// SoundInfo represents sound/music info
type SoundInfo struct {
	ID       uuid.UUID
	Title    string
	Artist   string
	CoverURL string
	UseCount int64
}

// FeedReason explains why a video was shown
type FeedReason struct {
	Type        string
	Description string
	Scores      map[string]float64
}

// FeedType constants
const (
	FeedTypeFYP             = "fyp"
	FeedTypeFollowing       = "following"
	FeedTypeNearby          = "nearby"
	FeedTypeTrending        = "trending"
	FeedTypeDiscoverHome    = "discover_home"
	FeedTypeDiscoverSection = "discover_section"
	FeedTypeCategory        = "category"
	FeedTypeHashtag         = "hashtag"
	FeedTypeSound           = "sound"
)

// TrendingPeriod constants
const (
	TrendingPeriodHourly  = "hourly"
	TrendingPeriodDaily   = "daily"
	TrendingPeriodWeekly  = "weekly"
	TrendingPeriodMonthly = "monthly"
)

// ContentType constants
const (
	ContentTypeContent  = "content"
	ContentTypeVideo    = "video"
	ContentTypeCreator  = "creator"
	ContentTypeHashtag  = "hashtag"
	ContentTypeSound    = "sound"
	ContentTypeCategory = "category"
)

// PreferenceLevel constants
const (
	PreferenceLevelLoved    = 1
	PreferenceLevelLiked    = 2
	PreferenceLevelNeutral  = 3
	PreferenceLevelDisliked = 4
	PreferenceLevelHidden   = 5
)

// FeedReasonType constants
const (
	FeedReasonFollowing      = "following"
	FeedReasonNearby         = "nearby"
	FeedReasonTrending       = "trending"
	FeedReasonSimilarContent = "similar_content"
	FeedReasonSimilarUsers   = "similar_users"
	FeedReasonHashtag        = "hashtag"
	FeedReasonSound          = "sound"
	FeedReasonCreator        = "creator"
	FeedReasonNewCreator     = "new_creator"
	FeedReasonRelevant       = "relevant"
)

const (
	DiscoverSectionRecommended         = "recommended"
	DiscoverSectionUrgentGigs          = "urgent_gigs"
	DiscoverSectionNearbyGigs          = "nearby_gigs"
	DiscoverSectionRemoteAndHybridGigs = "remote_and_hybrid_gigs"
	DiscoverSectionVideos              = "videos"
	DiscoverSectionPeople              = "people"
	DiscoverSectionTopics              = "topics"
)

const (
	DiscoverNoticeMissingLocation = "missing_location"
	DiscoverNoticeLocationStale   = "location_stale"
	DiscoverNoticeNoNearbyGigs    = "no_nearby_gigs"
)

// CloudEventEnvelope represents the CloudEvents v1.0 structure
type CloudEventEnvelope struct {
	SpecVersion string          `json:"specversion"`
	Type        string          `json:"type"`
	Source      string          `json:"source"`
	ID          string          `json:"id"`
	Time        time.Time       `json:"time"`
	Data        json.RawMessage `json:"data"`
}

// Event types consumed by feed-service
const (
	EventTypeLikeCreated                  = "interaction.like.created"
	EventTypeLikeDeleted                  = "interaction.like.deleted"
	EventTypeCommentCreated               = "interaction.comment.created"
	EventTypeCommentUpdated               = "interaction.comment.updated"
	EventTypeCommentDeleted               = "interaction.comment.deleted"
	EventTypeShareCreated                 = "interaction.share.created"
	EventTypeShareDeleted                 = "interaction.share.deleted"
	EventTypeBookmarkCreated              = "interaction.bookmark.created"
	EventTypeBookmarkDeleted              = "interaction.bookmark.deleted"
	EventTypeViewStarted                  = "interaction.view.started"
	EventTypeViewCounted                  = "interaction.view.counted"
	EventTypeViewCompleted                = "interaction.view.completed"
	EventTypeVideoCreated                 = "video.upload.completed"
	EventTypeVideoDeleted                 = "video.deleted"
	EventTypeUserDiscoverySettingsUpdated = "user.discovery_settings.updated"
)
