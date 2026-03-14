package service

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	"git.xsenth.com/neosenth/vihi-feed-service/internal/cache"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/config"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/interactionclient"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/jobclient"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/mlclient"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/models"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/repository"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/userclient"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/videoclient"
	"git.xsenth.com/neosenth/vihi-feed-service/pkg/errutil"
	feedv1 "git.xsenth.com/neosenth/vihi-gen-go/feed/v1"
	jobv1 "git.xsenth.com/neosenth/vihi-gen-go/job/v1"
	videov1 "git.xsenth.com/neosenth/vihi-gen-go/video/v1"
	"github.com/google/uuid"
)

// FeedService handles feed generation and management
type FeedService struct {
	feedRepo           *repository.FeedRepository
	locationRepo       *repository.LocationRepository
	videoScoreRepo     *repository.VideoScoreRepository
	cache              *cache.FeedCache
	mlClient           *mlclient.Client
	interactionClient  *interactionclient.Client
	interactionEnabled bool
	videoClient        *videoclient.Client
	userClient         *userclient.Client
	jobClient          *jobclient.Client
	config             *config.FeedSettings
	backfillMu         sync.Mutex
	fallbackVideoIDs   map[uuid.UUID]struct{}
}

func feedVariantFYP(includeSeen bool) string {
	return fmt.Sprintf("include_seen:%t", includeSeen)
}

func feedVariantFollowing(includeSeen bool) string {
	return fmt.Sprintf("include_seen:%t", includeSeen)
}

func feedVariantNearby(loc *models.Location, radiusKm float64) string {
	if loc == nil {
		return ""
	}
	return fmt.Sprintf("lat:%.6f:lng:%.6f:r:%.2f", loc.Latitude, loc.Longitude, radiusKm)
}

// NewFeedService creates a new feed service
func NewFeedService(
	feedRepo *repository.FeedRepository,
	locationRepo *repository.LocationRepository,
	videoScoreRepo *repository.VideoScoreRepository,
	cache *cache.FeedCache,
	mlClient *mlclient.Client,
	interactionClient *interactionclient.Client,
	interactionEnabled bool,
	videoClient *videoclient.Client,
	userClient *userclient.Client,
	jobClient *jobclient.Client,
	cfg *config.FeedSettings,
) *FeedService {
	return &FeedService{
		feedRepo:           feedRepo,
		locationRepo:       locationRepo,
		videoScoreRepo:     videoScoreRepo,
		cache:              cache,
		mlClient:           mlClient,
		interactionClient:  interactionClient,
		interactionEnabled: interactionEnabled,
		videoClient:        videoClient,
		userClient:         userClient,
		jobClient:          jobClient,
		config:             cfg,
		fallbackVideoIDs:   make(map[uuid.UUID]struct{}),
	}
}

// GetForYouFeed returns personalized For You Page feed
func (s *FeedService) GetForYouFeed(ctx context.Context, userID uuid.UUID, loc *models.Location, page, pageSize int, includeSeen bool) ([]models.FeedVideo, int64, error) {
	cacheVariant := feedVariantFYP(includeSeen)
	// Try cache first
	if cached, err := s.cache.GetFeed(ctx, userID, models.FeedTypeFYP, cacheVariant); err == nil && cached != nil {
		start := (page - 1) * pageSize
		end := start + pageSize
		if start >= len(cached) {
			return nil, int64(len(cached)), nil
		}
		if end > len(cached) {
			end = len(cached)
		}
		out := cached[start:end]
		s.enrichFeedVideos(ctx, userID, out)
		return out, int64(len(cached)), nil
	}

	// Get user's engagement profile for personalization
	profile, _ := s.feedRepo.GetUserEngagementProfile(ctx, userID)

	// Get hidden content
	hiddenVideos, _ := s.feedRepo.GetHiddenVideoIDs(ctx, userID)
	hiddenCreators, _ := s.feedRepo.GetHiddenCreatorIDs(ctx, userID)

	// Get seen videos (for dedup)
	var seenVideoIDs []uuid.UUID
	if !includeSeen {
		seenVideoIDs, _ = s.feedRepo.GetRecentSeenVideoIDs(ctx, userID, 500)
	}

	// Build candidate pool from multiple sources
	candidates := make([]models.FeedVideo, 0, s.config.FYPSize)

	// Source 1: Nearby videos (if location available)
	if loc != nil && loc.Latitude != 0 && loc.Longitude != 0 {
		nearbyScores, err := s.videoScoreRepo.GetNearbyVideos(ctx, loc.Latitude, loc.Longitude, s.config.DefaultNearbyRadiusKm, 30)
		if err == nil {
			for _, score := range nearbyScores {
				video := s.videoScoreToFeedVideo(&score, models.FeedReasonNearby)
				candidates = append(candidates, video)
			}
		}
	}

	// Source 2: Top quality videos (fallback / mixing)
	// If ML service is available, get personalized recommendations
	var mlVideos []*feedv1.ScoredVideo
	var err error
	if s.mlClient != nil {
		// Convert exclude list
		excludeIDs := make([]string, 0, len(hiddenVideos)+len(seenVideoIDs))
		for _, id := range hiddenVideos {
			excludeIDs = append(excludeIDs, id.String())
		}
		if !includeSeen {
			for _, id := range seenVideoIDs {
				excludeIDs = append(excludeIDs, id.String())
			}
		}

		mlVideos, err = s.mlClient.GetRecommendations(ctx, userID.String(), int32(s.config.FYPSize), "fyp", excludeIDs)
		if err != nil {
			log.Printf("Failed to get ML recommendations: %v", err)
			// Fallback to existing logic below will handle it
		}
	}

	if len(mlVideos) > 0 {
		// Hydrate videos from ML
		videoIDs := make([]uuid.UUID, 0, len(mlVideos))
		scoreMap := make(map[uuid.UUID]*feedv1.ScoredVideo)
		for _, v := range mlVideos {
			if uid, err := uuid.Parse(v.VideoId); err == nil {
				videoIDs = append(videoIDs, uid)
				scoreMap[uid] = v
			}
		}

		scores, _ := s.videoScoreRepo.GetVideoScores(ctx, videoIDs)
		// Maintain order from ML
		for _, vid := range videoIDs {
			if score, ok := scores[vid]; ok {
				video := s.videoScoreToFeedVideo(score, models.FeedReasonRelevant) // New reason? Using 'relevant' or existing
				// Override score with ML score? Or just trust order?
				// For now trust order.
				candidates = append(candidates, video)
			}
		}
	}

	// If we don't have enough candidates from ML (or it failed), fill with Trending/Quality
	if len(candidates) < s.config.FYPSize {
		topVideos, err := s.videoScoreRepo.GetTopVideosByQuality(ctx, 50)
		if err == nil {
			seenCandidates := make(map[uuid.UUID]struct{}, len(candidates))
			for _, c := range candidates {
				seenCandidates[c.VideoID] = struct{}{}
			}
			for _, score := range topVideos {
				if _, exists := seenCandidates[score.VideoID]; !exists {
					video := s.videoScoreToFeedVideo(&score, models.FeedReasonTrending)
					candidates = append(candidates, video)
					seenCandidates[score.VideoID] = struct{}{}
				}
			}
		}
	}

	// Filter out hidden/seen content
	candidates = s.filterVideos(candidates, hiddenVideos, hiddenCreators, seenVideoIDs)

	// Score and rank candidates
	candidates = s.rankVideos(ctx, candidates, userID, loc, profile)

	// Limit to feed size
	if len(candidates) > s.config.FYPSize {
		candidates = candidates[:s.config.FYPSize]
	}

	// Cache the result
	if err := s.cache.SetFeed(ctx, userID, models.FeedTypeFYP, cacheVariant, candidates, s.config.FYPCacheTTL); err != nil {
		log.Printf("Failed to cache FYP feed: %v", err)
	}

	// Paginate
	start := (page - 1) * pageSize
	end := start + pageSize
	if start >= len(candidates) {
		return nil, int64(len(candidates)), nil
	}
	if end > len(candidates) {
		end = len(candidates)
	}

	out := candidates[start:end]
	s.enrichFeedVideos(ctx, userID, out)
	return out, int64(len(candidates)), nil
}

// GetFollowingFeed returns videos from followed creators
func (s *FeedService) GetFollowingFeed(ctx context.Context, userID uuid.UUID, followingIDs []uuid.UUID, page, pageSize int, includeSeen bool) ([]models.FeedVideo, int64, bool, error) {
	cacheVariant := feedVariantFollowing(includeSeen)
	// Try cache first
	if cached, err := s.cache.GetFeed(ctx, userID, models.FeedTypeFollowing, cacheVariant); err == nil && cached != nil {
		start := (page - 1) * pageSize
		end := start + pageSize
		if start >= len(cached) {
			return nil, int64(len(cached)), false, nil
		}
		if end > len(cached) {
			end = len(cached)
		}
		out := cached[start:end]
		s.enrichFeedVideos(ctx, userID, out)
		return out, int64(len(cached)), false, nil
	}

	if len(followingIDs) == 0 {
		return nil, 0, false, nil
	}

	// Get videos from followed creators
	scores, err := s.videoScoreRepo.GetVideosByCreators(ctx, followingIDs, s.config.FollowingSize*2)
	if err != nil {
		return nil, 0, false, errutil.WrapError(err, "failed to get following videos")
	}

	candidates := make([]models.FeedVideo, 0, len(scores))
	for _, score := range scores {
		video := s.videoScoreToFeedVideo(&score, models.FeedReasonFollowing)
		candidates = append(candidates, video)
	}

	// Get seen videos
	var seenVideoIDs []uuid.UUID
	if !includeSeen {
		seenVideoIDs, _ = s.feedRepo.GetRecentSeenVideoIDs(ctx, userID, 500)
	}

	// Get hidden content
	hiddenVideos, _ := s.feedRepo.GetHiddenVideoIDs(ctx, userID)
	hiddenCreators, _ := s.feedRepo.GetHiddenCreatorIDs(ctx, userID)

	// Filter
	candidates = s.filterVideos(candidates, hiddenVideos, hiddenCreators, seenVideoIDs)

	// Sort by recency + engagement
	candidates = s.rankFollowingVideos(candidates)

	// Limit
	if len(candidates) > s.config.FollowingSize {
		candidates = candidates[:s.config.FollowingSize]
	}

	// Cache
	if err := s.cache.SetFeed(ctx, userID, models.FeedTypeFollowing, cacheVariant, candidates, s.config.FollowingCacheTTL); err != nil {
		log.Printf("Failed to cache following feed: %v", err)
	}

	// Check for new content
	hasNew := len(candidates) > 0 && time.Since(candidates[0].CreatedAt) < 24*time.Hour

	// Paginate
	start := (page - 1) * pageSize
	end := start + pageSize
	if start >= len(candidates) {
		return nil, int64(len(candidates)), hasNew, nil
	}
	if end > len(candidates) {
		end = len(candidates)
	}

	out := candidates[start:end]
	s.enrichFeedVideos(ctx, userID, out)
	return out, int64(len(candidates)), hasNew, nil
}

// GetNearbyFeed returns videos near user's location
func (s *FeedService) GetNearbyFeed(ctx context.Context, userID uuid.UUID, loc *models.Location, radiusKm float64, page, pageSize int) ([]models.FeedVideo, int64, error) {
	if loc == nil || loc.Latitude == 0 || loc.Longitude == 0 {
		return nil, 0, errutil.ErrInvalidLocation
	}

	if radiusKm <= 0 {
		radiusKm = s.config.DefaultNearbyRadiusKm
	}
	if radiusKm > s.config.MaxNearbyRadiusKm {
		radiusKm = s.config.MaxNearbyRadiusKm
	}

	cacheVariant := feedVariantNearby(loc, radiusKm)
	// Try cache first
	if cached, err := s.cache.GetFeed(ctx, userID, models.FeedTypeNearby, cacheVariant); err == nil && cached != nil {
		start := (page - 1) * pageSize
		end := start + pageSize
		if start >= len(cached) {
			return nil, int64(len(cached)), nil
		}
		if end > len(cached) {
			end = len(cached)
		}
		out := cached[start:end]
		s.enrichFeedVideos(ctx, userID, out)
		return out, int64(len(cached)), nil
	}

	// Get nearby videos
	scores, err := s.videoScoreRepo.GetNearbyVideos(ctx, loc.Latitude, loc.Longitude, radiusKm, s.config.NearbySize*2)
	if err != nil {
		return nil, 0, errutil.WrapError(err, "failed to get nearby videos")
	}

	candidates := make([]models.FeedVideo, 0, len(scores))
	for _, score := range scores {
		video := s.videoScoreToFeedVideo(&score, models.FeedReasonNearby)
		// Calculate distance
		if score.Latitude.Valid && score.Longitude.Valid {
			video.DistanceKm = haversineDistance(loc.Latitude, loc.Longitude, score.Latitude.Float64, score.Longitude.Float64)
		}
		candidates = append(candidates, video)
	}

	// Get hidden content
	hiddenVideos, _ := s.feedRepo.GetHiddenVideoIDs(ctx, userID)
	hiddenCreators, _ := s.feedRepo.GetHiddenCreatorIDs(ctx, userID)
	seenVideoIDs, _ := s.feedRepo.GetRecentSeenVideoIDs(ctx, userID, 200)

	// Filter
	candidates = s.filterVideos(candidates, hiddenVideos, hiddenCreators, seenVideoIDs)

	// Limit
	if len(candidates) > s.config.NearbySize {
		candidates = candidates[:s.config.NearbySize]
	}

	// Cache
	if err := s.cache.SetFeed(ctx, userID, models.FeedTypeNearby, cacheVariant, candidates, s.config.NearbyCacheTTL); err != nil {
		log.Printf("Failed to cache nearby feed: %v", err)
	}

	// Paginate
	total := int64(len(candidates))
	start := (page - 1) * pageSize
	end := start + pageSize
	if start >= len(candidates) {
		return nil, total, nil
	}
	if end > len(candidates) {
		end = len(candidates)
	}

	out := candidates[start:end]
	s.enrichFeedVideos(ctx, userID, out)
	return out, total, nil
}

// GetTrendingFeed returns trending videos. userID may be uuid.Nil for unauthenticated callers (no enrichment).
func (s *FeedService) GetTrendingFeed(ctx context.Context, userID uuid.UUID, period, countryCode string, page, pageSize int) ([]models.FeedVideo, int64, error) {
	if period == "" {
		period = models.TrendingPeriodDaily
	}

	// Try cache first
	if cached, err := s.cache.GetTrending(ctx, period, countryCode); err == nil && cached != nil {
		start := (page - 1) * pageSize
		end := start + pageSize
		if start >= len(cached) {
			return nil, int64(len(cached)), nil
		}
		if end > len(cached) {
			end = len(cached)
		}
		out := cached[start:end]
		s.enrichFeedVideos(ctx, userID, out)
		return out, int64(len(cached)), nil
	}

	// Get from database
	trending, err := s.feedRepo.GetTrendingVideos(ctx, period, countryCode, s.config.TrendingSize, 0)
	if err != nil {
		return nil, 0, errutil.WrapError(err, "failed to get trending videos")
	}

	// Get video scores for additional data
	videoIDs := make([]uuid.UUID, len(trending))
	for i, t := range trending {
		videoIDs[i] = t.VideoID
	}

	scores, _ := s.videoScoreRepo.GetVideoScores(ctx, videoIDs)

	candidates := make([]models.FeedVideo, 0, len(trending))
	for _, t := range trending {
		var video models.FeedVideo
		if score, ok := scores[t.VideoID]; ok {
			video = s.videoScoreToFeedVideo(score, models.FeedReasonTrending)
		} else {
			video = models.FeedVideo{
				VideoID: t.VideoID,
				FeedReason: &models.FeedReason{
					Type:        models.FeedReasonTrending,
					Description: "Trending",
				},
			}
		}
		candidates = append(candidates, video)
	}

	// Cache
	if err := s.cache.SetTrending(ctx, period, countryCode, candidates, s.config.TrendingCacheTTL); err != nil {
		log.Printf("Failed to cache trending feed: %v", err)
	}

	// Paginate
	total := int64(len(candidates))
	start := (page - 1) * pageSize
	end := start + pageSize
	if start >= len(candidates) {
		return nil, total, nil
	}
	if end > len(candidates) {
		end = len(candidates)
	}

	out := candidates[start:end]
	s.enrichFeedVideos(ctx, userID, out)
	return out, total, nil
}

// GetCreatorFeed returns videos for a creator (calls InternalVideoService.GetUserVideos, enriches with engagement + interaction).
// When viewerID == creatorID (own profile), passes requesting_user_id so the video service returns all visibilities (processing/draft).
func (s *FeedService) GetCreatorFeed(ctx context.Context, viewerID, creatorID uuid.UUID, limit, offset int) ([]models.FeedVideo, int64, *models.CreatorSummary, error) {
	if s.videoClient == nil {
		return nil, 0, nil, errutil.ErrInternal
	}
	requestingUserID := ""
	if viewerID == creatorID {
		requestingUserID = creatorID.String()
	}
	videos, total, err := s.videoClient.GetUserVideos(ctx, creatorID.String(), requestingUserID, limit, offset)
	if err != nil {
		return nil, 0, nil, err
	}
	out, err := s.discoveryVideosToFeed(ctx, viewerID, videos)
	if err != nil {
		return nil, 0, nil, err
	}
	var creator *models.CreatorSummary
	if len(out) > 0 && out[0].Creator != nil {
		creator = out[0].Creator
	}
	return out, total, creator, nil
}

// GetVideosByHashtag returns videos with the given hashtag (calls InternalVideoService, enriches with interaction).
func (s *FeedService) GetVideosByHashtag(ctx context.Context, userID uuid.UUID, hashtag string, limit, offset int) ([]models.FeedVideo, int64, error) {
	if s.videoClient == nil {
		return nil, 0, errutil.ErrInternal
	}
	videos, total, err := s.videoClient.GetVideosByHashtag(ctx, hashtag, limit, offset)
	if err != nil {
		return nil, 0, err
	}
	out, err := s.discoveryVideosToFeed(ctx, userID, videos)
	if err != nil {
		return nil, 0, err
	}
	return out, total, nil
}

// GetVideosByLocation returns videos near the location.
func (s *FeedService) GetVideosByLocation(ctx context.Context, userID uuid.UUID, lat, lng, radiusKm float64, limit, offset int) ([]models.FeedVideo, int64, error) {
	if s.videoClient == nil {
		return nil, 0, errutil.ErrInternal
	}
	videos, total, err := s.videoClient.GetVideosByLocation(ctx, lat, lng, radiusKm, limit, offset)
	if err != nil {
		return nil, 0, err
	}
	out, err := s.discoveryVideosToFeed(ctx, userID, videos)
	if err != nil {
		return nil, 0, err
	}
	return out, total, nil
}

// SearchVideos returns videos matching the query.
func (s *FeedService) SearchVideos(ctx context.Context, userID uuid.UUID, query string, limit, offset int) ([]models.FeedVideo, int64, error) {
	if s.videoClient == nil {
		return nil, 0, errutil.ErrInternal
	}
	videos, total, err := s.videoClient.SearchVideos(ctx, query, limit, offset)
	if err != nil {
		return nil, 0, err
	}
	out, err := s.discoveryVideosToFeed(ctx, userID, videos)
	if err != nil {
		return nil, 0, err
	}
	return out, total, nil
}

// GetBookmarkFeed returns FeedVideos for the user's bookmarks (Saved tab).
func (s *FeedService) GetBookmarkFeed(ctx context.Context, userID uuid.UUID, page, pageSize int, collectionID *string) ([]models.FeedVideo, int64, error) {
	if s.interactionClient == nil {
		return nil, 0, errutil.ErrInternal
	}
	var collID *uuid.UUID
	if collectionID != nil && strings.TrimSpace(*collectionID) != "" {
		parsed, err := uuid.Parse(*collectionID)
		if err != nil {
			return nil, 0, errutil.ErrInvalidInput
		}
		collID = &parsed
	}
	items, total, err := s.interactionClient.GetUserBookmarks(ctx, userID, collID, page, pageSize)
	if err != nil {
		return nil, 0, err
	}
	if len(items) == 0 {
		return nil, total, nil
	}
	videoIDs := make([]uuid.UUID, len(items))
	for i, item := range items {
		videoIDs[i] = item.VideoID
	}
	requester := &userID
	out, err := s.batchGetFeedVideosByVideoIDs(ctx, videoIDs, requester)
	if err != nil {
		return nil, 0, err
	}
	return out, total, nil
}

// GetJobPostedFeed returns FeedVideos for jobs posted by creatorID (Jobs Posted tab).
func (s *FeedService) GetJobPostedFeed(ctx context.Context, creatorID, requestingUserID uuid.UUID, page, pageSize int, statusFilter string) ([]models.FeedVideo, int64, error) {
	if s.jobClient == nil {
		return nil, 0, errutil.ErrInternal
	}
	jobs, total, err := s.jobClient.ListMyPostedJobs(ctx, creatorID, statusFilter, page, pageSize)
	if err != nil {
		return nil, 0, err
	}
	if len(jobs) == 0 {
		return nil, total, nil
	}
	videoIDs := make([]uuid.UUID, 0, len(jobs))
	for _, j := range jobs {
		if j == nil || j.VideoId == "" {
			continue
		}
		videoID, err := uuid.Parse(j.VideoId)
		if err != nil {
			continue
		}
		videoIDs = append(videoIDs, videoID)
	}
	if len(videoIDs) == 0 {
		return nil, total, nil
	}
	requester := &requestingUserID
	out, err := s.batchGetFeedVideosByVideoIDs(ctx, videoIDs, requester)
	if err != nil {
		return nil, 0, err
	}
	return out, total, nil
}

// GetJobDoneFeed returns FeedVideos for jobs completed by userID as worker (Jobs Done tab).
func (s *FeedService) GetJobDoneFeed(ctx context.Context, userID, requestingUserID uuid.UUID, page, pageSize int, statusFilter string) ([]models.FeedVideo, int64, error) {
	if s.jobClient == nil {
		return nil, 0, errutil.ErrInternal
	}
	orders, total, err := s.jobClient.ListMyOrders(ctx, userID, statusFilter, page, pageSize)
	if err != nil {
		return nil, 0, err
	}
	if len(orders) == 0 {
		return nil, total, nil
	}
	jobIDs := make([]string, 0, len(orders))
	for _, o := range orders {
		if o != nil && o.JobId != "" {
			jobIDs = append(jobIDs, o.JobId)
		}
	}
	if len(jobIDs) == 0 {
		return nil, total, nil
	}
	jobsMap, err := s.jobClient.BatchGetJobsByJobIds(ctx, jobIDs)
	if err != nil {
		return nil, 0, err
	}
	videoIDs := make([]uuid.UUID, 0, len(jobIDs))
	for _, jobID := range jobIDs {
		j := jobsMap[jobID]
		if j == nil || j.VideoId == "" {
			continue
		}
		videoID, err := uuid.Parse(j.VideoId)
		if err != nil {
			continue
		}
		videoIDs = append(videoIDs, videoID)
	}
	if len(videoIDs) == 0 {
		return nil, total, nil
	}
	requester := &requestingUserID
	out, err := s.batchGetFeedVideosByVideoIDs(ctx, videoIDs, requester)
	if err != nil {
		return nil, 0, err
	}
	return out, total, nil
}

// SearchHashtags returns hashtags matching the query (delegates to InternalVideoService).
func (s *FeedService) SearchHashtags(ctx context.Context, query string, limit int32) ([]*videov1.Hashtag, error) {
	if s.videoClient == nil {
		return nil, errutil.ErrInternal
	}
	return s.videoClient.SearchHashtags(ctx, query, limit)
}

// UpdateUserLocation updates user's location
func (s *FeedService) UpdateUserLocation(ctx context.Context, userID uuid.UUID, loc *models.Location) error {
	if loc == nil || loc.Latitude == 0 || loc.Longitude == 0 {
		return errutil.ErrInvalidLocation
	}

	userLoc := &models.UserLocation{
		UserID:    userID,
		Latitude:  loc.Latitude,
		Longitude: loc.Longitude,
	}
	if loc.City != "" {
		userLoc.City.String = loc.City
		userLoc.City.Valid = true
	}
	if loc.Country != "" {
		userLoc.Country.String = loc.Country
		userLoc.Country.Valid = true
	}
	if loc.CountryCode != "" {
		userLoc.CountryCode.String = loc.CountryCode
		userLoc.CountryCode.Valid = true
	}
	if loc.PlaceName != "" {
		userLoc.PlaceName.String = loc.PlaceName
		userLoc.PlaceName.Valid = true
	}

	if err := s.locationRepo.UpsertUserLocation(ctx, userLoc); err != nil {
		return errutil.WrapError(err, "failed to update location")
	}

	// Cache location
	if err := s.cache.SetUserLocation(ctx, userID, loc, 1*time.Hour); err != nil {
		log.Printf("Failed to cache user location: %v", err)
	}

	// Invalidate nearby feed
	s.cache.InvalidateFeed(ctx, userID, models.FeedTypeNearby, "")

	return nil
}

// MarkVideoSeen marks a video as seen
func (s *FeedService) MarkVideoSeen(ctx context.Context, userID, videoID uuid.UUID, watchTimeMs int, watchPercentage float64) error {
	seen := &models.SeenVideo{
		UserID:          userID,
		VideoID:         videoID,
		WatchTimeMs:     watchTimeMs,
		WatchPercentage: watchPercentage,
	}
	return s.feedRepo.MarkVideoSeen(ctx, seen)
}

// BatchMarkVideosSeen marks multiple videos as seen
func (s *FeedService) BatchMarkVideosSeen(ctx context.Context, videos []models.SeenVideo) (int, error) {
	if err := s.feedRepo.BatchMarkVideosSeen(ctx, videos); err != nil {
		return 0, err
	}
	return len(videos), nil
}

// HideVideo hides a video from user's feeds
func (s *FeedService) HideVideo(ctx context.Context, userID uuid.UUID, videoID, reason string) error {
	hidden := &models.HiddenContent{
		UserID:      userID,
		ContentType: models.ContentTypeVideo,
		ContentID:   videoID,
	}
	if reason != "" {
		hidden.Reason.String = reason
		hidden.Reason.Valid = true
	}
	return s.feedRepo.HideContent(ctx, hidden)
}

// NotInterested marks content as not interested
func (s *FeedService) NotInterested(ctx context.Context, userID uuid.UUID, contentType, contentID, reason string) error {
	hidden := &models.HiddenContent{
		UserID:      userID,
		ContentType: contentType,
		ContentID:   contentID,
	}
	if reason != "" {
		hidden.Reason.String = reason
		hidden.Reason.Valid = true
	}

	if err := s.feedRepo.HideContent(ctx, hidden); err != nil {
		return err
	}

	// Invalidate all feeds to apply the change
	return s.cache.InvalidateAllFeeds(ctx, userID)
}

// RefreshFeed forces a feed refresh
func (s *FeedService) RefreshFeed(ctx context.Context, userID uuid.UUID, feedType string) error {
	return s.cache.InvalidateFeed(ctx, userID, feedType, "")
}

// discoveryVideosToFeed converts InternalVideoService Video list to FeedVideo with scores and interaction state.
func (s *FeedService) discoveryVideosToFeed(ctx context.Context, userID uuid.UUID, videos []*videov1.Video) ([]models.FeedVideo, error) {
	if len(videos) == 0 {
		return nil, nil
	}
	videoIDs := make([]uuid.UUID, 0, len(videos))
	for _, v := range videos {
		if v == nil || v.Id == "" {
			continue
		}
		id, err := uuid.Parse(v.Id)
		if err != nil {
			continue
		}
		videoIDs = append(videoIDs, id)
	}
	scores, _ := s.videoScoreRepo.GetVideoScores(ctx, videoIDs)
	out := make([]models.FeedVideo, 0, len(videos))
	for _, v := range videos {
		if v == nil || v.Id == "" {
			continue
		}
		id, err := uuid.Parse(v.Id)
		if err != nil {
			continue
		}
		creatorID, _ := uuid.Parse(v.UserId)
		fv := models.FeedVideo{
			VideoID:     id,
			CreatorID:   creatorID,
			Hashtags:    v.Hashtags,
			CreatedAt:   time.Unix(v.CreatedAt, 0),
			PublishedAt: time.Unix(v.PublishedAt, 0),
		}
		if v.Creator != nil {
			fv.Creator = &models.CreatorSummary{
				ID:          creatorID,
				Username:    v.Creator.Username,
				DisplayName: v.Creator.Username,
				AvatarURL:   v.Creator.AvatarUrl,
			}
			if v.Creator.Id != "" {
				fv.Creator.ID, _ = uuid.Parse(v.Creator.Id)
			}
		}
		if v.Location != nil {
			fv.Location = &models.Location{
				Latitude:  v.Location.Latitude,
				Longitude: v.Location.Longitude,
				PlaceName: v.Location.PlaceName,
			}
		}
		if v.Sound != nil {
			soundID, _ := uuid.Parse(v.Sound.Id)
			fv.Sound = &models.SoundInfo{
				ID:       soundID,
				Title:    v.Sound.Title,
				Artist:   v.Sound.Artist,
				CoverURL: v.Sound.CoverUrl,
				UseCount: v.Sound.UseCount,
			}
		}
		if score := scores[id]; score != nil {
			fv.ViewCount = score.ViewCount
			fv.LikeCount = score.LikeCount
			fv.CommentCount = score.CommentCount
			fv.ShareCount = score.ShareCount
			fv.BookmarkCount = score.BookmarkCount
		}
		// Owner view: pass through visibility and status for "Processing" / "Draft" UI
		if v.Visibility != videov1.VideoVisibility_VIDEO_VISIBILITY_UNSPECIFIED {
			fv.Visibility = v.Visibility.String()
		}
		if v.Status != videov1.VideoStatus_VIDEO_STATUS_UNSPECIFIED {
			fv.VideoStatus = v.Status.String()
		}
		out = append(out, fv)
	}
	s.enrichFeedVideos(ctx, userID, out)
	return out, nil
}

// enrichFeedVideos runs interaction state, creator, video summary, and job summary enrichment on the slice in place.
func (s *FeedService) enrichFeedVideos(ctx context.Context, userID uuid.UUID, videos []models.FeedVideo) {
	s.enrichWithInteractionState(ctx, userID, videos)
	s.enrichWithCreator(ctx, videos)
	s.enrichWithVideoSummary(ctx, videos)
	s.enrichWithJobSummary(ctx, userID, videos)
}

// enrichWithInteractionState sets is_liked, is_bookmarked, is_following_creator, is_commented on videos using the interaction service.
func (s *FeedService) enrichWithInteractionState(ctx context.Context, userID uuid.UUID, videos []models.FeedVideo) {
	if s.interactionClient == nil || !s.interactionEnabled || len(videos) == 0 || userID == uuid.Nil {
		return
	}
	videoIDs := make([]uuid.UUID, len(videos))
	for i := range videos {
		videoIDs[i] = videos[i].VideoID
	}
	states, err := s.interactionClient.BatchGetVideoInteractionStates(ctx, userID, videoIDs)
	if err != nil {
		log.Printf("Feed: failed to get interaction states: %v", err)
		return
	}
	for i := range videos {
		if state, ok := states[videos[i].VideoID]; ok {
			videos[i].IsLiked = state.IsLiked
			videos[i].IsBookmarked = state.IsBookmarked
			videos[i].IsFollowingCreator = state.IsFollowingCreator
			videos[i].IsCommented = state.IsCommented
		}
	}
}

// enrichWithCreator attaches creator summaries from the user service (when userClient is set).
func (s *FeedService) enrichWithCreator(ctx context.Context, videos []models.FeedVideo) {
	if s.userClient == nil || len(videos) == 0 {
		return
	}
	creatorIDs := make([]uuid.UUID, 0, len(videos))
	seen := make(map[uuid.UUID]bool)
	for i := range videos {
		id := videos[i].CreatorID
		if !seen[id] {
			seen[id] = true
			creatorIDs = append(creatorIDs, id)
		}
	}
	summaries, err := s.userClient.GetUsersBatch(ctx, creatorIDs)
	if err != nil {
		log.Printf("Feed: failed to get creator summaries: %v", err)
		return
	}
	for i := range videos {
		if c := summaries[videos[i].CreatorID]; c != nil {
			videos[i].Creator = c
		}
	}
}

// enrichWithVideoSummary attaches playback URLs and caption from the video service (when videoClient is set).
func (s *FeedService) enrichWithVideoSummary(ctx context.Context, videos []models.FeedVideo) {
	if s.videoClient == nil || len(videos) == 0 {
		return
	}
	videoIDs := make([]string, len(videos))
	for i := range videos {
		videoIDs[i] = videos[i].VideoID.String()
	}
	playbackMap, err := s.videoClient.BatchGetPlaybackURLs(ctx, videoIDs)
	if err != nil {
		log.Printf("Feed: failed to get playback URLs: %v", err)
		return
	}
	for i := range videos {
		info := playbackMap[videos[i].VideoID.String()]
		if info != nil {
			videos[i].VideoSummary = &models.VideoSummary{
				HlsUrl:       info.HlsUrl,
				ThumbnailUrl: info.ThumbnailUrl,
				Caption:      info.Caption,
			}
		}
	}
}

// enrichWithJobSummary sets is_job and job summary for videos that have an associated job (InternalJobService.BatchGetJobsByVideoIds).
func (s *FeedService) enrichWithJobSummary(ctx context.Context, userID uuid.UUID, videos []models.FeedVideo) {
	if s.jobClient == nil || len(videos) == 0 {
		return
	}
	videoIDs := make([]string, len(videos))
	for i := range videos {
		videoIDs[i] = videos[i].VideoID.String()
	}
	jobs := s.fetchJobsByVideoIDs(ctx, videoIDs)
	if len(jobs) == 0 {
		return
	}
	jobIDs := make([]string, 0, len(jobs))
	for _, job := range jobs {
		if job != nil && job.Id != "" {
			jobIDs = append(jobIDs, job.Id)
		}
	}
	bidStates := map[string]*jobv1.BidStateByJob{}
	if userID != uuid.Nil && len(jobIDs) > 0 {
		states, err := s.jobClient.BatchGetBidStatesByBidder(ctx, jobIDs, userID.String())
		if err != nil {
			log.Printf("Feed: failed to get bid states: %v", err)
		} else {
			bidStates = states
		}
	}
	for i := range videos {
		vid := videos[i].VideoID.String()
		if job := jobs[vid]; job != nil {
			videos[i].IsJob = true
			summary := jobProtoToSummary(job)
			if summary != nil {
				if state := bidStates[job.Id]; state != nil {
					summary.HasBid = state.HasBid
					summary.MyBidID = state.BidId
				}
				isOpen := job.Status == jobv1.JobStatus_JOB_STATUS_OPEN
				summary.CanBid = isOpen && !summary.HasBid
			}
			videos[i].JobSummary = summary
		}
	}
}

// jobProtoToSummary converts a job proto to feed model JobSummary.
func jobProtoToSummary(job *jobv1.Job) *models.JobSummary {
	if job == nil {
		return nil
	}
	s := &models.JobSummary{
		JobID:          job.Id,
		Title:          job.Title,
		Tags:           job.Tags,
		EstimatedPrice: job.EstimatedPrice,
		AcceptedPrice:  job.AcceptedPrice,
		Currency:       job.Currency,
		BidCount:       job.TotalBidCount,
		LocationName:   job.LocationName,
		Deadline:       job.Deadline,
	}
	if job.Status != jobv1.JobStatus_JOB_STATUS_UNSPECIFIED {
		s.JobStatus = job.Status.String()
	}
	if job.JobType != jobv1.JobType_JOB_TYPE_UNSPECIFIED {
		s.JobType = job.JobType.String()
	}
	if job.Urgency != jobv1.JobUrgency_JOB_URGENCY_UNSPECIFIED {
		s.Urgency = job.Urgency.String()
	}
	return s
}

// SharePreviewOutput is the aggregated share-preview payload for web/social (used by share-link-service).
type SharePreviewOutput struct {
	ThumbnailURL     string
	Caption          string
	CreatorName      string
	CreatorAvatarURL string
	AppDeepLink      string
	LikeCount        int64
	CommentCount     int64
	ShareCount       int64
	IsJob            bool
	Job              *models.JobSummary
}

// batchGetFeedVideosByVideoIDs builds FeedVideo payloads for multiple video IDs using batched RPCs.
// Preserves input order; skips videos that are not public/ready (no BatchGetPlaybackURLs entry).
// Use this instead of calling GetFeedVideoByVideoID in a loop to avoid N+1 queries.
func (s *FeedService) batchGetFeedVideosByVideoIDs(ctx context.Context, videoIDs []uuid.UUID, requestingUserID *uuid.UUID) ([]models.FeedVideo, error) {
	if s.videoClient == nil || len(videoIDs) == 0 {
		return nil, nil
	}
	ids := make([]string, len(videoIDs))
	for i, id := range videoIDs {
		ids[i] = id.String()
	}
	playbackMap, err := s.videoClient.BatchGetPlaybackURLs(ctx, ids)
	if err != nil {
		return nil, err
	}
	if len(playbackMap) == 0 {
		return nil, nil
	}
	// Filter to only videos with playback info
	readyIDs := make([]uuid.UUID, 0, len(videoIDs))
	for _, id := range videoIDs {
		if playbackMap[id.String()] != nil {
			readyIDs = append(readyIDs, id)
		}
	}
	if len(readyIDs) == 0 {
		return nil, nil
	}
	scores, _ := s.videoScoreRepo.GetVideoScores(ctx, readyIDs)
	out := make([]models.FeedVideo, 0, len(readyIDs))
	for _, id := range readyIDs {
		info := playbackMap[id.String()]
		if info == nil {
			continue
		}
		fv := models.FeedVideo{
			VideoID: id,
			VideoSummary: &models.VideoSummary{
				HlsUrl:       info.HlsUrl,
				ThumbnailUrl: info.ThumbnailUrl,
				Caption:      info.Caption,
			},
		}
		if score := scores[id]; score != nil {
			fv.CreatorID = score.CreatorID
			fv.ViewCount = score.ViewCount
			fv.LikeCount = score.LikeCount
			fv.CommentCount = score.CommentCount
			fv.ShareCount = score.ShareCount
			fv.BookmarkCount = score.BookmarkCount
			fv.CreatedAt = score.CreatedAt
			fv.PublishedAt = score.CreatedAt
		}
		out = append(out, fv)
	}
	userID := uuid.Nil
	if requestingUserID != nil {
		userID = *requestingUserID
	}
	s.enrichWithCreator(ctx, out)
	s.enrichWithJobSummary(ctx, userID, out)
	s.enrichWithInteractionState(ctx, userID, out)
	return out, nil
}

// GetFeedVideoByVideoID builds a canonical FeedVideo payload for a single video_id.
// It relies on BatchGetPlaybackURLs as the readiness/public gate and enriches counts/creator/job.
func (s *FeedService) GetFeedVideoByVideoID(ctx context.Context, videoID uuid.UUID, requestingUserID *uuid.UUID) (*models.FeedVideo, error) {
	if s.videoClient == nil {
		return nil, errutil.ErrUnavailable
	}
	playbackMap, err := s.videoClient.BatchGetPlaybackURLs(ctx, []string{videoID.String()})
	if err != nil {
		return nil, err
	}
	info := playbackMap[videoID.String()]
	if info == nil {
		return nil, errutil.ErrNotFound
	}
	out := &models.FeedVideo{
		VideoID: videoID,
		VideoSummary: &models.VideoSummary{
			HlsUrl:       info.HlsUrl,
			ThumbnailUrl: info.ThumbnailUrl,
			Caption:      info.Caption,
		},
	}
	score, _ := s.videoScoreRepo.GetVideoScore(ctx, videoID)
	if score != nil {
		out.CreatorID = score.CreatorID
		out.ViewCount = score.ViewCount
		out.LikeCount = score.LikeCount
		out.CommentCount = score.CommentCount
		out.ShareCount = score.ShareCount
		out.BookmarkCount = score.BookmarkCount
		out.CreatedAt = score.CreatedAt
		out.PublishedAt = score.CreatedAt
	} else if s.interactionClient != nil {
		// Fallback: if projection row is missing, fetch counters from interaction source-of-truth.
		stats, statsErr := s.interactionClient.GetVideoEngagementStats(ctx, videoID)
		if statsErr == nil && stats != nil {
			out.ViewCount = stats.ViewCount
			out.LikeCount = stats.LikeCount
			out.CommentCount = stats.CommentCount
			out.ShareCount = stats.ShareCount
			out.BookmarkCount = stats.BookmarkCount
			if upsertErr := s.videoScoreRepo.UpsertEngagementCounts(
				ctx,
				videoID,
				stats.ViewCount,
				stats.LikeCount,
				stats.CommentCount,
				stats.ShareCount,
				stats.BookmarkCount,
			); upsertErr != nil {
				log.Printf("Feed: failed to backfill missing video_score row for %s: %v", videoID, upsertErr)
			}
		}
		s.enqueueFallbackVideoID(videoID)
	}
	if out.CreatorID != uuid.Nil && s.userClient != nil {
		summaries, _ := s.userClient.GetUsersBatch(ctx, []uuid.UUID{out.CreatorID})
		if c := summaries[out.CreatorID]; c != nil {
			out.Creator = c
		}
	}
	if s.jobClient != nil {
		jobs := s.fetchJobsByVideoIDs(ctx, []string{videoID.String()})
		if job := jobs[videoID.String()]; job != nil {
			out.IsJob = true
			out.JobSummary = jobProtoToSummary(job)
		} else {
			log.Printf("Feed: job mapping miss for video_id=%s", videoID)
		}
	}
	if requestingUserID != nil && *requestingUserID != uuid.Nil {
		v := []models.FeedVideo{*out}
		s.enrichWithInteractionState(ctx, *requestingUserID, v)
		*out = v[0]
	}
	return out, nil
}

func (s *FeedService) fetchJobsByVideoIDs(ctx context.Context, videoIDs []string) map[string]*jobv1.Job {
	if s.jobClient == nil || len(videoIDs) == 0 {
		return nil
	}
	jobs, err := s.jobClient.BatchGetJobsByVideoIds(ctx, videoIDs)
	if err != nil {
		log.Printf("Feed: BatchGetJobsByVideoIds failed: %v", err)
		return nil
	}
	return jobs
}

func (s *FeedService) enqueueFallbackVideoID(videoID uuid.UUID) {
	s.backfillMu.Lock()
	defer s.backfillMu.Unlock()
	if len(s.fallbackVideoIDs) >= s.config.ProjectionFallbackQueueMax {
		return
	}
	s.fallbackVideoIDs[videoID] = struct{}{}
}

func (s *FeedService) dequeueFallbackVideoIDs(max int) []uuid.UUID {
	if max <= 0 {
		max = 100
	}
	s.backfillMu.Lock()
	defer s.backfillMu.Unlock()
	out := make([]uuid.UUID, 0, max)
	for id := range s.fallbackVideoIDs {
		out = append(out, id)
		delete(s.fallbackVideoIDs, id)
		if len(out) >= max {
			break
		}
	}
	return out
}

// RunProjectionBackfill periodically reconciles projection counters with interaction source-of-truth.
func (s *FeedService) RunProjectionBackfill(ctx context.Context, interval time.Duration, batchSize int) {
	if interval <= 0 {
		interval = 10 * time.Minute
	}
	if batchSize <= 0 {
		batchSize = 200
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	reconcileOnce := func() {
		if s.interactionClient == nil {
			return
		}
		ids := s.dequeueFallbackVideoIDs(batchSize)
		if len(ids) < batchSize {
			remaining := batchSize - len(ids)
			recent, err := s.videoScoreRepo.ListRecentVideoIDs(ctx, remaining)
			if err == nil {
				seen := make(map[uuid.UUID]bool, len(ids))
				for _, id := range ids {
					seen[id] = true
				}
				for _, id := range recent {
					if !seen[id] {
						ids = append(ids, id)
					}
				}
			}
		}
		for _, id := range ids {
			stats, err := s.interactionClient.GetVideoEngagementStats(ctx, id)
			if err != nil || stats == nil {
				continue
			}
			if upsertErr := s.videoScoreRepo.UpsertEngagementCounts(
				ctx,
				id,
				stats.ViewCount,
				stats.LikeCount,
				stats.CommentCount,
				stats.ShareCount,
				stats.BookmarkCount,
			); upsertErr != nil {
				log.Printf("Feed: projection reconcile upsert failed for %s: %v", id, upsertErr)
			}
		}
	}

	reconcileOnce()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			reconcileOnce()
		}
	}
}

// GetSharePreview aggregates share-preview data for a video using existing APIs only:
// BatchGetPlaybackURLs (thumbnail, caption), GetVideoScore (counts, creator_id), GetUsersBatch (creator name, avatar).
// Returns errutil.ErrNotFound if the video is not public/ready (no BatchGetPlaybackURLs entry).
func (s *FeedService) GetSharePreview(ctx context.Context, videoID uuid.UUID) (*SharePreviewOutput, error) {
	fv, err := s.GetFeedVideoByVideoID(ctx, videoID, nil)
	if err != nil {
		return nil, err
	}
	out := &SharePreviewOutput{
		ThumbnailURL: fv.VideoSummary.ThumbnailUrl,
		Caption:      fv.VideoSummary.Caption,
		LikeCount:    fv.LikeCount,
		CommentCount: fv.CommentCount,
		ShareCount:   fv.ShareCount,
		IsJob:        fv.IsJob,
		Job:          fv.JobSummary,
	}
	base := strings.TrimSuffix(s.config.ShareLinkBaseURL, "/")
	out.AppDeepLink = base + "/v/" + videoID.String()
	if fv.Creator != nil {
		out.CreatorName = fv.Creator.Username
		out.CreatorAvatarURL = fv.Creator.AvatarURL
	}
	return out, nil
}

// Helper methods

func (s *FeedService) videoScoreToFeedVideo(score *models.VideoScore, reasonType string) models.FeedVideo {
	video := models.FeedVideo{
		VideoID:       score.VideoID,
		CreatorID:     score.CreatorID,
		ViewCount:     score.ViewCount,
		LikeCount:     score.LikeCount,
		CommentCount:  score.CommentCount,
		ShareCount:    score.ShareCount,
		BookmarkCount: score.BookmarkCount,
		CreatedAt:     score.CreatedAt,
		FeedReason: &models.FeedReason{
			Type: reasonType,
			Scores: map[string]float64{
				"quality":    score.QualityScore,
				"engagement": score.EngagementRate,
			},
		},
	}
	if score.Latitude.Valid && score.Longitude.Valid {
		video.Location = &models.Location{
			Latitude:  score.Latitude.Float64,
			Longitude: score.Longitude.Float64,
		}
	}
	return video
}

func (s *FeedService) filterVideos(videos []models.FeedVideo, hiddenVideos, hiddenCreators, seenVideos []uuid.UUID) []models.FeedVideo {
	hiddenVideoSet := make(map[uuid.UUID]bool, len(hiddenVideos))
	for _, id := range hiddenVideos {
		hiddenVideoSet[id] = true
	}

	hiddenCreatorSet := make(map[uuid.UUID]bool, len(hiddenCreators))
	for _, id := range hiddenCreators {
		hiddenCreatorSet[id] = true
	}

	seenSet := make(map[uuid.UUID]bool, len(seenVideos))
	for _, id := range seenVideos {
		seenSet[id] = true
	}

	result := make([]models.FeedVideo, 0, len(videos))
	for _, v := range videos {
		if hiddenVideoSet[v.VideoID] {
			continue
		}
		if hiddenCreatorSet[v.CreatorID] {
			continue
		}
		if seenSet[v.VideoID] {
			continue
		}
		result = append(result, v)
	}
	return result
}

func (s *FeedService) rankVideos(ctx context.Context, videos []models.FeedVideo, userID uuid.UUID, loc *models.Location, profile *models.UserEngagementProfile) []models.FeedVideo {
	// Simple scoring for now - will be replaced with ML service
	for i := range videos {
		score := 0.0

		// Engagement score
		if videos[i].ViewCount > 0 {
			engagementRate := float64(videos[i].LikeCount+videos[i].CommentCount+videos[i].ShareCount) / float64(videos[i].ViewCount)
			score += engagementRate * s.config.EngagementWeight * 100
		}

		// Location score
		if loc != nil && videos[i].Location != nil {
			dist := videos[i].DistanceKm
			if dist == 0 && videos[i].Location.Latitude != 0 {
				dist = haversineDistance(loc.Latitude, loc.Longitude, videos[i].Location.Latitude, videos[i].Location.Longitude)
				videos[i].DistanceKm = dist
			}
			locScore := locationScore(dist)
			score += locScore * s.config.LocationWeight * 100
		}

		// Recency score
		age := time.Since(videos[i].CreatedAt).Hours()
		recencyScore := 1.0 / (1.0 + age/24.0) // Decay over days
		score += recencyScore * s.config.RecencyWeight * 100

		// Affinity score
		if profile != nil && len(videos[i].Hashtags) > 0 {
			var hashtagAffinities map[string]float64
			if err := json.Unmarshal(profile.HashtagAffinities, &hashtagAffinities); err == nil {
				affinitySum := 0.0
				for _, tag := range videos[i].Hashtags {
					if weight, ok := hashtagAffinities[tag]; ok {
						affinitySum += weight
					}
				}
				// Normalize affinity score based on number of matched tags (simplified)
				if len(videos[i].Hashtags) > 0 {
					affinityScore := math.Min(affinitySum, 1.0) // Cap at 1.0
					score += affinityScore * s.config.AffinityWeight * 100
				}
			}
		}

		if videos[i].FeedReason != nil {
			videos[i].FeedReason.Scores["total"] = score
		}
	}

	sort.Slice(videos, func(i, j int) bool {
		iScore := 0.0
		jScore := 0.0
		if videos[i].FeedReason != nil {
			iScore = videos[i].FeedReason.Scores["total"]
		}
		if videos[j].FeedReason != nil {
			jScore = videos[j].FeedReason.Scores["total"]
		}
		return jScore > iScore
	})

	return videos
}

func (s *FeedService) rankFollowingVideos(videos []models.FeedVideo) []models.FeedVideo {
	sort.Slice(videos, func(i, j int) bool {
		iTime := videos[i].CreatedAt.Unix()
		jTime := videos[j].CreatedAt.Unix()
		if videos[i].ViewCount > 0 {
			engRate := float64(videos[i].LikeCount) / float64(videos[i].ViewCount)
			iTime += int64(engRate * 3600)
		}
		if videos[j].ViewCount > 0 {
			engRate := float64(videos[j].LikeCount) / float64(videos[j].ViewCount)
			jTime += int64(engRate * 3600)
		}
		return jTime > iTime
	})
	return videos
}

// locationScore returns a score based on distance
func locationScore(distanceKm float64) float64 {
	if distanceKm < 50 {
		return 1.0
	} else if distanceKm < 200 {
		return 0.7
	} else if distanceKm < 1000 {
		return 0.4
	}
	return 0.1
}

// haversineDistance calculates distance between two points in km
func haversineDistance(lat1, lon1, lat2, lon2 float64) float64 {
	const R = 6371.0 // Earth radius in km

	dLat := (lat2 - lat1) * math.Pi / 180.0
	dLon := (lon2 - lon1) * math.Pi / 180.0

	a := math.Sin(dLat/2)*math.Sin(dLat/2) +
		math.Cos(lat1*math.Pi/180.0)*math.Cos(lat2*math.Pi/180.0)*
			math.Sin(dLon/2)*math.Sin(dLon/2)
	c := 2 * math.Atan2(math.Sqrt(a), math.Sqrt(1-a))

	return R * c
}
