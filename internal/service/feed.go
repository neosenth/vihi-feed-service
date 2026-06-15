package service

import (
	"context"
	"database/sql"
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
	"git.xsenth.com/neosenth/vihi-feed-service/internal/contentclient"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/gigclient"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/interactionclient"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/mlclient"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/models"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/observability"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/repository"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/searchclient"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/userclient"
	"git.xsenth.com/neosenth/vihi-feed-service/pkg/errutil"
	commonv1 "git.xsenth.com/neosenth/vihi-gen-go/common/v1"
	contentv1 "git.xsenth.com/neosenth/vihi-gen-go/content/v1"
	feedv1 "git.xsenth.com/neosenth/vihi-gen-go/feed/v1"
	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	"github.com/google/uuid"
)

// FeedService handles feed generation and management
type FeedService struct {
	feedRepo           *repository.FeedRepository
	locationRepo       userLocationRepository
	contentScoreRepo   *repository.ContentScoreRepository
	cache              feedCache
	mlClient           mlRecommendationsClient
	interactionClient  *interactionclient.Client
	interactionEnabled bool
	contentClient      *contentclient.Client
	userClient         blockStatusResolver
	gigClient          *gigclient.Client
	searchClient       popularSearchSource
	config             *config.FeedSettings
	mlConfig           *config.FeedMLConfig
	now                func() time.Time
	backfillMu         sync.Mutex
	fallbackContentIDs map[uuid.UUID]struct{}
}

type ProjectionReconcileFilter struct {
	ContentIDs    []uuid.UUID
	Limit         int
	IncludeRecent bool
	DrainFallback bool
}

type ProjectionReconcileResult struct {
	Selected int
	Updated  int
	Failed   int
}

type blockStatusResolver interface {
	GetBlockedUserIDs(ctx context.Context, requesterID uuid.UUID, targetIDs []uuid.UUID) (map[uuid.UUID]bool, error)
	GetUsersBatch(ctx context.Context, userIDs []uuid.UUID) (map[uuid.UUID]*models.CreatorSummary, error)
	GetFeedDiscoverySettings(ctx context.Context, userID uuid.UUID) (*models.FeedDiscoverySettings, error)
	GetFollowing(ctx context.Context, userID uuid.UUID, limit, offset int) ([]uuid.UUID, int64, error)
	BatchGetFollowRelationships(ctx context.Context, viewerID uuid.UUID, targetIDs []uuid.UUID) (map[uuid.UUID]userclient.FollowRelationship, error)
}

type popularSearchSource interface {
	GetPopularSearches(ctx context.Context, limit int32) (*searchclient.PopularSearchesResult, error)
}

type userLocationRepository interface {
	GetUserLocation(ctx context.Context, userID uuid.UUID) (*models.UserLocation, error)
	UpsertUserLocation(ctx context.Context, loc *models.UserLocation) error
	GetNearbyRecipientsWithinRadius(ctx context.Context, lat, lng, maxRadiusKm float64, defaultRadiusKm, limit int) ([]repository.NearbyRecipient, error)
}

type feedCache interface {
	GetFeed(ctx context.Context, userID uuid.UUID, feedType, variant string) ([]models.FeedContent, error)
	SetFeed(ctx context.Context, userID uuid.UUID, feedType, variant string, videos []models.FeedContent, ttl time.Duration) error
	InvalidateFeed(ctx context.Context, userID uuid.UUID, feedType, variant string) error
	InvalidateAllFeeds(ctx context.Context, userID uuid.UUID) error
	GetTrending(ctx context.Context, period, region string) ([]models.FeedContent, error)
	SetTrending(ctx context.Context, period, region string, videos []models.FeedContent, ttl time.Duration) error
	GetUserLocation(ctx context.Context, userID uuid.UUID) (*models.Location, error)
	SetUserLocation(ctx context.Context, userID uuid.UUID, loc *models.Location, ttl time.Duration) error
	GetFeedDiscoverySettings(ctx context.Context, userID uuid.UUID) (*models.FeedDiscoverySettings, error)
	SetFeedDiscoverySettings(ctx context.Context, userID uuid.UUID, settings *models.FeedDiscoverySettings, ttl time.Duration) error
	DeleteFeedDiscoverySettings(ctx context.Context, userID uuid.UUID) error
	GetDiscoverHome(ctx context.Context, userID uuid.UUID, variant string) (*models.DiscoverHome, error)
	SetDiscoverHome(ctx context.Context, userID uuid.UUID, variant string, home *models.DiscoverHome, ttl time.Duration) error
	DeleteDiscoverHome(ctx context.Context, userID uuid.UUID) error
	GetDiscoverSection(ctx context.Context, userID uuid.UUID, variant string) (*models.DiscoverSectionPage, error)
	SetDiscoverSection(ctx context.Context, userID uuid.UUID, variant string, page *models.DiscoverSectionPage, ttl time.Duration) error
	DeleteDiscoverSection(ctx context.Context, userID uuid.UUID) error
}

type mlRecommendationsClient interface {
	GetRecommendations(ctx context.Context, request mlclient.RecommendationRequest) (*mlclient.RecommendationResponse, error)
	RankNotificationRecipients(ctx context.Context, request mlclient.NotificationRecipientRequest) (*mlclient.NotificationRecipientResponse, error)
	EnsureItemIngested(ctx context.Context, contentID, creatorID string) (*mlclient.EnsureItemIngestedResponse, error)
}

type viewerLocationSource string

const (
	viewerLocationSourceRequest viewerLocationSource = "request"
	viewerLocationSourceStored  viewerLocationSource = "stored"
	viewerLocationSourceIP      viewerLocationSource = "gateway_geo"
)

const (
	viewerLocationFreshTTL                = 30 * time.Minute
	viewerLocationExpiryTTL               = 24 * time.Hour
	viewerLocationUpdateCooldown          = 5 * time.Minute
	viewerLocationMinDisplacementKm       = 0.25
	viewerLocationForceRefreshKm          = 2.0
	viewerLocationCacheTTL                = 24 * time.Hour
	discoverySettingsCacheTTL             = 2 * time.Minute
	discoverCacheTTL                      = 2 * time.Minute
	defaultGigRadiusKm              int32 = 15
	discoverDataVersion                   = "v3"
)

var allowedGigRadiusKm = []int32{1, 5, 10, 15, 25, 50}

type ResolvedViewerLocation struct {
	Location        *models.Location
	Source          viewerLocationSource
	AcceptedAt      time.Time
	FreshForRanking bool
}

func defaultFeedDiscoverySettings() models.FeedDiscoverySettings {
	return models.FeedDiscoverySettings{
		ShowOnlyNearbyGigs: false,
		GigRadiusKm:        defaultGigRadiusKm,
	}
}

const (
	discoverRecommendedLimit    = 8
	discoverUrgentLimit         = 10
	discoverNearbyLimit         = 10
	discoverRemoteHybridLimit   = 10
	discoverVideosLimit         = 18
	discoverPeopleLimit         = 12
	discoverTopicsLimit         = 12
	discoverTopicHashtagLimit   = 8
	discoverTopicSearchesLimit  = 8
	discoverMaxPageSize         = 50
	discoverDefaultSectionSize  = 20
	discoverCandidatePoolFactor = 3
)

func discoverHomeVariant(settings models.FeedDiscoverySettings, resolvedLoc *ResolvedViewerLocation, sectionPageSize int) string {
	return fmt.Sprintf(
		"version:%s:nearby_only:%t:radius:%d:%s:page_size:%d",
		discoverDataVersion,
		settings.ShowOnlyNearbyGigs,
		settings.GigRadiusKm,
		viewerLocationBucket(resolvedLoc),
		sectionPageSize,
	)
}

func discoverSectionVariant(sectionType string, settings models.FeedDiscoverySettings, resolvedLoc *ResolvedViewerLocation, page, pageSize int) string {
	return fmt.Sprintf(
		"version:%s:section:%s:nearby_only:%t:radius:%d:%s:page:%d:page_size:%d",
		discoverDataVersion,
		sectionType,
		settings.ShowOnlyNearbyGigs,
		settings.GigRadiusKm,
		viewerLocationBucket(resolvedLoc),
		page,
		pageSize,
	)
}

func feedVariantFYP(includeSeen bool, settings models.FeedDiscoverySettings, resolvedLoc *ResolvedViewerLocation) string {
	return fmt.Sprintf(
		"include_seen:%t:nearby_only:%t:radius:%d:%s",
		includeSeen,
		settings.ShowOnlyNearbyGigs,
		settings.GigRadiusKm,
		viewerLocationBucket(resolvedLoc),
	)
}

func feedVariantFollowing(includeSeen bool, settings models.FeedDiscoverySettings, resolvedLoc *ResolvedViewerLocation) string {
	return fmt.Sprintf(
		"include_seen:%t:nearby_only:%t:radius:%d:%s",
		includeSeen,
		settings.ShowOnlyNearbyGigs,
		settings.GigRadiusKm,
		viewerLocationBucket(resolvedLoc),
	)
}

func feedVariantNearby(loc *models.Location, radiusKm float64) string {
	if loc == nil {
		return ""
	}
	return fmt.Sprintf("lat:%.6f:lng:%.6f:r:%.2f", loc.Latitude, loc.Longitude, radiusKm)
}

func viewerLocationBucket(resolvedLoc *ResolvedViewerLocation) string {
	if resolvedLoc == nil || !resolvedLoc.FreshForRanking || resolvedLoc.Location == nil {
		return "loc:none"
	}
	switch resolvedLoc.Source {
	case viewerLocationSourceIP:
		return fmt.Sprintf("loc:ip:%.1f:%.1f", resolvedLoc.Location.Latitude, resolvedLoc.Location.Longitude)
	default:
		return fmt.Sprintf("loc:gps:%.2f:%.2f", resolvedLoc.Location.Latitude, resolvedLoc.Location.Longitude)
	}
}

// NewFeedService creates a new feed service
func NewFeedService(
	feedRepo *repository.FeedRepository,
	locationRepo *repository.LocationRepository,
	contentScoreRepo *repository.ContentScoreRepository,
	cache *cache.FeedCache,
	mlClient *mlclient.Client,
	interactionClient *interactionclient.Client,
	interactionEnabled bool,
	contentClient *contentclient.Client,
	userClient *userclient.Client,
	gigClient *gigclient.Client,
	searchClient *searchclient.Client,
	cfg *config.FeedSettings,
	mlCfg *config.FeedMLConfig,
) *FeedService {
	return &FeedService{
		feedRepo:           feedRepo,
		locationRepo:       locationRepo,
		contentScoreRepo:   contentScoreRepo,
		cache:              cache,
		mlClient:           mlClient,
		interactionClient:  interactionClient,
		interactionEnabled: interactionEnabled,
		contentClient:      contentClient,
		userClient:         userClient,
		gigClient:          gigClient,
		searchClient:       searchClient,
		config:             cfg,
		mlConfig:           mlCfg,
		now:                time.Now,
		fallbackContentIDs: make(map[uuid.UUID]struct{}),
	}
}

// GetForYouFeed returns personalized For You Page feed
func (s *FeedService) GetForYouFeed(ctx context.Context, userID uuid.UUID, loc *models.Location, gatewayGeoLoc *models.Location, page, pageSize int, includeSeen bool) ([]models.FeedContent, int64, error) {
	startedAt := time.Now()
	outcome := "ok"
	defer func() {
		observability.RecordSurfaceRequest("for_you", outcome, time.Since(startedAt))
	}()

	settings := s.loadFeedDiscoverySettings(ctx, userID)
	resolvedLoc, err := s.ResolveEffectiveViewerLocationWithGatewayGeo(ctx, userID, loc, gatewayGeoLoc)
	if err != nil {
		log.Printf("[location] effective_location_lookup_failed user_id=%s err=%v", userID, err)
	}
	observeSurfaceLocationState("for_you", resolvedLoc)
	rankingLoc := freshRankingLocation(resolvedLoc)
	preciseLoc := preciseFreshRankingLocation(resolvedLoc)
	policySettings := locationPolicySettings(settings, resolvedLoc)
	cacheBaseVariant := feedVariantFYP(includeSeen, settings, resolvedLoc)
	cacheVariant := rankerVariant(cacheBaseVariant, s.deterministicRankerVariant())
	if s.isMLEnabledForUser(feedv1.RankingSurface_RANKING_SURFACE_FOR_YOU_MIXED, userID) {
		cacheVariant = rankerVariant(cacheBaseVariant, s.configuredMLRankerVariant())
	}
	// Try cache first
	if cached, err := s.cache.GetFeed(ctx, userID, models.FeedTypeFYP, cacheVariant); err == nil && cached != nil {
		observability.RecordSurfaceCache("for_you", rankerMetricLabel(cacheVariant), true)
		cached, err = s.filterBlockedFeedContents(ctx, userID, cached)
		if err != nil {
			outcome = "error"
			return nil, 0, err
		}
		start := (page - 1) * pageSize
		end := start + pageSize
		if start >= len(cached) {
			observability.IncEmptySurfaceResult("for_you")
			return nil, int64(len(cached)), nil
		}
		if end > len(cached) {
			end = len(cached)
		}
		out := cached[start:end]
		s.enrichFeedContents(ctx, userID, out)
		s.applyViewerDistances(out, preciseLoc)
		if len(out) == 0 {
			observability.IncEmptySurfaceResult("for_you")
		}
		return out, int64(len(cached)), nil
	}
	observability.RecordSurfaceCache("for_you", rankerMetricLabel(cacheVariant), false)

	// Get user's engagement profile for personalization
	profile, _ := s.feedRepo.GetUserEngagementProfile(ctx, userID)

	// Get hidden content
	hiddenContents, _ := s.feedRepo.GetHiddenHeroMediaAssetIDs(ctx, userID)
	hiddenCreators, _ := s.feedRepo.GetHiddenCreatorIDs(ctx, userID)

	// Get seen content (for dedup)
	var seenContentIDs []string
	if !includeSeen {
		seenContentIDs, _ = s.feedRepo.GetRecentSeenHeroMediaAssetIDs(ctx, userID, 500)
	}

	candidates, err := s.loadForYouCandidates(
		ctx,
		userID,
		rankingLoc,
		settings,
		fypCandidatePoolTarget,
	)
	if err != nil {
		outcome = "error"
		return nil, 0, err
	}

	candidates = s.preparePersonalizedFeedCandidates(ctx, userID, candidates, hiddenContents, hiddenCreators, seenContentIDs, policySettings, rankingLoc)
	candidates = s.rankFeedItems(ctx, candidates, userID, rankingLoc, profile)
	rerankOutcome := s.rerankCandidatesWithML(
		ctx,
		userID,
		feedv1.RankingSurface_RANKING_SURFACE_FOR_YOU_MIXED,
		feedv1.FeedType_FEED_TYPE_FOR_YOU,
		candidates,
		policySettings,
		preciseLoc,
		fypCandidatePoolTarget,
		applyForYouDiversity,
	)
	candidates = rerankOutcome.Items
	if rerankOutcome.Err != nil && s.cache != nil {
		fallbackVariant := rankerVariant(cacheBaseVariant, s.fallbackRankerVariant())
		if cachedFallback, cacheErr := s.cache.GetFeed(ctx, userID, models.FeedTypeFYP, fallbackVariant); cacheErr == nil && cachedFallback != nil {
			observability.RecordSurfaceCache("for_you", rankerMetricLabel(fallbackVariant), true)
			cachedFallback, err = s.filterBlockedFeedContents(ctx, userID, cachedFallback)
			if err != nil {
				outcome = "error"
				return nil, 0, err
			}
			start := (page - 1) * pageSize
			end := start + pageSize
			if start >= len(cachedFallback) {
				observability.IncEmptySurfaceResult("for_you")
				return nil, int64(len(cachedFallback)), nil
			}
			if end > len(cachedFallback) {
				end = len(cachedFallback)
			}
			out := cachedFallback[start:end]
			s.enrichFeedContents(ctx, userID, out)
			s.applyViewerDistances(out, preciseLoc)
			if len(out) == 0 {
				observability.IncEmptySurfaceResult("for_you")
			}
			return out, int64(len(cachedFallback)), nil
		}
		observability.RecordSurfaceCache("for_you", rankerMetricLabel(fallbackVariant), false)
	}

	s.applyViewerDistances(candidates, rankingLoc)
	candidates = s.applyGigRadiusPolicy(candidates, policySettings, rankingLoc)

	// Limit to feed size
	if len(candidates) > s.config.FYPSize {
		candidates = candidates[:s.config.FYPSize]
	}
	candidates, err = s.filterBlockedFeedContents(ctx, userID, candidates)
	if err != nil {
		outcome = "error"
		return nil, 0, err
	}
	s.applyViewerDistances(candidates, preciseLoc)

	// Cache the result
	cacheTTL := s.config.FYPCacheTTL
	if rerankOutcome.Ranker == s.fallbackRankerVariant() {
		cacheTTL = s.fallbackMLCacheTTL(cacheTTL)
	}
	cacheVariant = rankerVariant(cacheBaseVariant, rerankOutcome.Ranker)
	if err := s.cache.SetFeed(ctx, userID, models.FeedTypeFYP, cacheVariant, candidates, cacheTTL); err != nil {
		log.Printf("Failed to cache FYP feed: %v", err)
	}

	// Paginate
	start := (page - 1) * pageSize
	end := start + pageSize
	if start >= len(candidates) {
		observability.IncEmptySurfaceResult("for_you")
		return nil, int64(len(candidates)), nil
	}
	if end > len(candidates) {
		end = len(candidates)
	}

	out := candidates[start:end]
	s.enrichFeedContents(ctx, userID, out)
	s.applyViewerDistances(out, preciseLoc)
	if len(out) == 0 {
		observability.IncEmptySurfaceResult("for_you")
	}
	return out, int64(len(candidates)), nil
}

// GetFollowingFeed returns videos from followed creators
func (s *FeedService) GetFollowingFeed(ctx context.Context, userID uuid.UUID, followingIDs []uuid.UUID, loc *models.Location, gatewayGeoLoc *models.Location, page, pageSize int, includeSeen bool) ([]models.FeedContent, int64, bool, error) {
	startedAt := time.Now()
	outcome := "ok"
	defer func() {
		observability.RecordSurfaceRequest("following", outcome, time.Since(startedAt))
	}()

	settings := s.loadFeedDiscoverySettings(ctx, userID)
	resolvedLoc, err := s.ResolveEffectiveViewerLocationWithGatewayGeo(ctx, userID, loc, gatewayGeoLoc)
	if err != nil {
		log.Printf("[location] following_effective_location_lookup_failed user_id=%s err=%v", userID, err)
	}
	observeSurfaceLocationState("following", resolvedLoc)
	rankingLoc := freshRankingLocation(resolvedLoc)
	preciseLoc := preciseFreshRankingLocation(resolvedLoc)
	policySettings := locationPolicySettings(settings, resolvedLoc)
	cacheBaseVariant := feedVariantFollowing(includeSeen, settings, resolvedLoc)
	cacheVariant := rankerVariant(cacheBaseVariant, s.deterministicRankerVariant())
	if s.isMLEnabledForUser(feedv1.RankingSurface_RANKING_SURFACE_FOLLOWING, userID) {
		cacheVariant = rankerVariant(cacheBaseVariant, s.configuredMLRankerVariant())
	}
	// Try cache first
	if cached, err := s.cache.GetFeed(ctx, userID, models.FeedTypeFollowing, cacheVariant); err == nil && cached != nil {
		observability.RecordSurfaceCache("following", rankerMetricLabel(cacheVariant), true)
		cached, err = s.filterBlockedFeedContents(ctx, userID, cached)
		if err != nil {
			outcome = "error"
			return nil, 0, false, err
		}
		start := (page - 1) * pageSize
		end := start + pageSize
		if start >= len(cached) {
			observability.IncEmptySurfaceResult("following")
			return nil, int64(len(cached)), false, nil
		}
		if end > len(cached) {
			end = len(cached)
		}
		out := cached[start:end]
		s.enrichFeedContents(ctx, userID, out)
		s.applyViewerDistances(out, preciseLoc)
		hasNew := len(cached) > 0 && s.timeNow().Sub(cached[0].CreatedAt) < 24*time.Hour
		if len(out) == 0 {
			observability.IncEmptySurfaceResult("following")
		}
		return out, int64(len(cached)), hasNew, nil
	}
	observability.RecordSurfaceCache("following", rankerMetricLabel(cacheVariant), false)

	if len(followingIDs) == 0 {
		observability.IncEmptySurfaceResult("following")
		return nil, 0, false, nil
	}

	// Get content from followed creators.
	scores, err := s.contentScoreRepo.GetContentsByCreators(ctx, followingIDs, followingCandidatePoolTarget)
	if err != nil {
		outcome = "error"
		return nil, 0, false, errutil.WrapError(err, "failed to get following videos")
	}

	candidates := make([]models.FeedContent, 0, len(scores))
	for _, score := range scores {
		video := s.contentScoreToFeedContent(&score, models.FeedReasonFollowing)
		candidates = append(candidates, video)
	}

	// Get seen content.
	var seenContentIDs []string
	if !includeSeen {
		seenContentIDs, _ = s.feedRepo.GetRecentSeenHeroMediaAssetIDs(ctx, userID, 500)
	}

	// Get hidden content.
	hiddenContents, _ := s.feedRepo.GetHiddenHeroMediaAssetIDs(ctx, userID)
	hiddenCreators, _ := s.feedRepo.GetHiddenCreatorIDs(ctx, userID)

	// Filter.
	candidates = s.preparePersonalizedFeedCandidates(ctx, userID, candidates, hiddenContents, hiddenCreators, seenContentIDs, policySettings, rankingLoc)

	// Sort by recency + engagement
	candidates = s.rankFollowingItems(candidates)
	rerankOutcome := s.rerankCandidatesWithML(
		ctx,
		userID,
		feedv1.RankingSurface_RANKING_SURFACE_FOLLOWING,
		feedv1.FeedType_FEED_TYPE_FOLLOWING,
		candidates,
		policySettings,
		preciseLoc,
		followingCandidatePoolTarget,
		applyContentIDDedupOnly,
	)
	candidates = rerankOutcome.Items
	if rerankOutcome.Err != nil && s.cache != nil {
		fallbackVariant := rankerVariant(cacheBaseVariant, s.fallbackRankerVariant())
		if cachedFallback, cacheErr := s.cache.GetFeed(ctx, userID, models.FeedTypeFollowing, fallbackVariant); cacheErr == nil && cachedFallback != nil {
			observability.RecordSurfaceCache("following", rankerMetricLabel(fallbackVariant), true)
			cachedFallback, err = s.filterBlockedFeedContents(ctx, userID, cachedFallback)
			if err != nil {
				outcome = "error"
				return nil, 0, false, err
			}
			start := (page - 1) * pageSize
			end := start + pageSize
			if start >= len(cachedFallback) {
				observability.IncEmptySurfaceResult("following")
				return nil, int64(len(cachedFallback)), false, nil
			}
			if end > len(cachedFallback) {
				end = len(cachedFallback)
			}
			out := cachedFallback[start:end]
			s.enrichFeedContents(ctx, userID, out)
			s.applyViewerDistances(out, preciseLoc)
			hasNew := len(cachedFallback) > 0 && s.timeNow().Sub(cachedFallback[0].CreatedAt) < 24*time.Hour
			if len(out) == 0 {
				observability.IncEmptySurfaceResult("following")
			}
			return out, int64(len(cachedFallback)), hasNew, nil
		}
		observability.RecordSurfaceCache("following", rankerMetricLabel(fallbackVariant), false)
	}
	s.applyViewerDistances(candidates, rankingLoc)
	candidates = s.applyGigRadiusPolicy(candidates, policySettings, rankingLoc)

	// Limit
	if len(candidates) > s.config.FollowingSize {
		candidates = candidates[:s.config.FollowingSize]
	}
	candidates, err = s.filterBlockedFeedContents(ctx, userID, candidates)
	if err != nil {
		outcome = "error"
		return nil, 0, false, err
	}
	s.applyViewerDistances(candidates, preciseLoc)

	// Cache
	cacheTTL := s.config.FollowingCacheTTL
	if rerankOutcome.Ranker == s.fallbackRankerVariant() {
		cacheTTL = s.fallbackMLCacheTTL(cacheTTL)
	}
	cacheVariant = rankerVariant(cacheBaseVariant, rerankOutcome.Ranker)
	if err := s.cache.SetFeed(ctx, userID, models.FeedTypeFollowing, cacheVariant, candidates, cacheTTL); err != nil {
		log.Printf("Failed to cache following feed: %v", err)
	}

	// Check for new content
	hasNew := len(candidates) > 0 && s.timeNow().Sub(candidates[0].CreatedAt) < 24*time.Hour

	// Paginate
	start := (page - 1) * pageSize
	end := start + pageSize
	if start >= len(candidates) {
		observability.IncEmptySurfaceResult("following")
		return nil, int64(len(candidates)), hasNew, nil
	}
	if end > len(candidates) {
		end = len(candidates)
	}

	out := candidates[start:end]
	s.enrichFeedContents(ctx, userID, out)
	s.applyViewerDistances(out, preciseLoc)
	if len(out) == 0 {
		observability.IncEmptySurfaceResult("following")
	}
	return out, int64(len(candidates)), hasNew, nil
}

func (s *FeedService) preparePersonalizedFeedCandidates(
	ctx context.Context,
	userID uuid.UUID,
	candidates []models.FeedContent,
	hiddenContents, hiddenCreators, seenContentIDs []string,
	settings models.FeedDiscoverySettings,
	rankingLoc *models.Location,
) []models.FeedContent {
	candidates = s.canonicalizeFeedContents(ctx, candidates)
	s.enrichWithGigSummary(ctx, userID, candidates)
	s.applyViewerDistances(candidates, rankingLoc)
	candidates = s.filterFeedItems(candidates, hiddenContents, hiddenCreators, seenContentIDs)
	return s.applyGigRadiusPolicy(candidates, settings, rankingLoc)
}

// GetNearbyFeed returns videos near user's location
func (s *FeedService) GetNearbyFeed(ctx context.Context, userID uuid.UUID, loc *models.Location, radiusKm float64, page, pageSize int) ([]models.FeedContent, int64, error) {
	if !isValidLocation(loc) {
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
		cached, err = s.filterBlockedFeedContents(ctx, userID, cached)
		if err != nil {
			return nil, 0, err
		}
		start := (page - 1) * pageSize
		end := start + pageSize
		if start >= len(cached) {
			return nil, int64(len(cached)), nil
		}
		if end > len(cached) {
			end = len(cached)
		}
		out := cached[start:end]
		s.enrichFeedContents(ctx, userID, out)
		return out, int64(len(cached)), nil
	}

	// Get nearby content.
	scores, err := s.contentScoreRepo.GetNearbyContents(ctx, loc.Latitude, loc.Longitude, radiusKm, s.config.NearbySize*2)
	if err != nil {
		return nil, 0, errutil.WrapError(err, "failed to get nearby videos")
	}

	candidates := make([]models.FeedContent, 0, len(scores))
	for _, score := range scores {
		video := s.contentScoreToFeedContent(&score, models.FeedReasonNearby)
		// Calculate distance
		if shouldExposeExactDistance(video) && score.Latitude.Valid && score.Longitude.Valid {
			video.DistanceKm = haversineDistance(loc.Latitude, loc.Longitude, score.Latitude.Float64, score.Longitude.Float64)
		}
		candidates = append(candidates, video)
	}

	// Get hidden content.
	hiddenContents, _ := s.feedRepo.GetHiddenHeroMediaAssetIDs(ctx, userID)
	hiddenCreators, _ := s.feedRepo.GetHiddenCreatorIDs(ctx, userID)
	seenContentIDs, _ := s.feedRepo.GetRecentSeenHeroMediaAssetIDs(ctx, userID, 200)

	// Filter.
	candidates = s.canonicalizeFeedContents(ctx, candidates)
	candidates = s.filterFeedItems(candidates, hiddenContents, hiddenCreators, seenContentIDs)

	// Limit
	if len(candidates) > s.config.NearbySize {
		candidates = candidates[:s.config.NearbySize]
	}
	candidates, err = s.filterBlockedFeedContents(ctx, userID, candidates)
	if err != nil {
		return nil, 0, err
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
	s.enrichFeedContents(ctx, userID, out)
	return out, total, nil
}

// GetTrendingFeed returns trending videos. userID may be uuid.Nil for unauthenticated callers (no enrichment).
func (s *FeedService) GetTrendingFeed(ctx context.Context, userID uuid.UUID, period, countryCode string, page, pageSize int) ([]models.FeedContent, int64, error) {
	if period == "" {
		period = models.TrendingPeriodDaily
	}

	// Try cache first
	if cached, err := s.cache.GetTrending(ctx, period, countryCode); err == nil && cached != nil {
		cached, err = s.filterBlockedFeedContents(ctx, userID, cached)
		if err != nil {
			return nil, 0, err
		}
		start := (page - 1) * pageSize
		end := start + pageSize
		if start >= len(cached) {
			return nil, int64(len(cached)), nil
		}
		if end > len(cached) {
			end = len(cached)
		}
		out := cached[start:end]
		s.enrichFeedContents(ctx, userID, out)
		return out, int64(len(cached)), nil
	}

	// Get from database
	trending, err := s.feedRepo.GetTrendingContents(ctx, period, countryCode, s.config.TrendingSize, 0)
	if err != nil {
		return nil, 0, errutil.WrapError(err, "failed to get trending videos")
	}

	contentIDs := make([]uuid.UUID, len(trending))
	for i, t := range trending {
		contentIDs[i] = t.ContentID
	}

	scores, _ := s.contentScoreRepo.GetContentScores(ctx, contentIDs)

	candidates := make([]models.FeedContent, 0, len(trending))
	for _, t := range trending {
		var video models.FeedContent
		if score, ok := scores[t.ContentID]; ok {
			video = s.contentScoreToFeedContent(score, models.FeedReasonTrending)
		} else {
			video = models.FeedContent{
				ContentID:       t.ContentID.String(),
				ContentType:     "video_post",
				VisibilityState: "public",
				FeedReason: &models.FeedReason{
					Type:        models.FeedReasonTrending,
					Description: "Trending",
				},
			}
		}
		candidates = append(candidates, video)
	}

	// Cache
	candidates = s.canonicalizeFeedContents(ctx, candidates)
	if err := s.cache.SetTrending(ctx, period, countryCode, candidates, s.config.TrendingCacheTTL); err != nil {
		log.Printf("Failed to cache trending feed: %v", err)
	}
	filteredCandidates, err := s.filterBlockedFeedContents(ctx, userID, candidates)
	if err != nil {
		return nil, 0, err
	}

	// Paginate
	total := int64(len(filteredCandidates))
	start := (page - 1) * pageSize
	end := start + pageSize
	if start >= len(filteredCandidates) {
		return nil, total, nil
	}
	if end > len(filteredCandidates) {
		end = len(filteredCandidates)
	}

	out := filteredCandidates[start:end]
	s.enrichFeedContents(ctx, userID, out)
	return out, total, nil
}

// GetCreatorFeed returns content for a creator from content-service and includes
// owner-only draft/private items only when viewerID == creatorID.
func (s *FeedService) GetCreatorFeed(ctx context.Context, viewerID, creatorID uuid.UUID, limit, offset int) ([]models.FeedContent, int64, *models.CreatorSummary, error) {
	if s.contentClient == nil {
		return nil, 0, nil, errutil.ErrInternal
	}
	if viewerID != uuid.Nil && viewerID != creatorID {
		blocked, err := s.isCreatorBlocked(ctx, viewerID, creatorID)
		if err != nil {
			return nil, 0, nil, err
		}
		if blocked {
			return nil, 0, nil, nil
		}
	}
	requestingUserID := ""
	includeOwnerFields := false
	if viewerID == creatorID {
		requestingUserID = creatorID.String()
		includeOwnerFields = true
	}
	items, total, err := s.contentClient.ListCreatorContentInternal(ctx, creatorID.String(), requestingUserID, limit, offset, nil)
	if err != nil {
		return nil, 0, nil, err
	}
	out, err := s.contentItemsToFeed(ctx, viewerID, items, includeOwnerFields)
	if err != nil {
		return nil, 0, nil, err
	}
	var creator *models.CreatorSummary
	if len(out) > 0 && out[0].Creator != nil {
		creator = out[0].Creator
	}
	return out, total, creator, nil
}

// GetContentByHashtag returns content with the given hashtag from content-service.
func (s *FeedService) GetContentByHashtag(ctx context.Context, userID uuid.UUID, hashtag string, limit, offset int) ([]models.FeedContent, int64, error) {
	if s.contentClient == nil {
		return nil, 0, errutil.ErrInternal
	}
	items, total, err := s.contentClient.GetContentsByHashtag(ctx, hashtag, limit, offset)
	if err != nil {
		return nil, 0, err
	}
	out, err := s.contentItemsToFeed(ctx, userID, items, false)
	if err != nil {
		return nil, 0, err
	}
	return out, total, nil
}

// GetContentByLocation returns content near the location from content-service.
func (s *FeedService) GetContentByLocation(ctx context.Context, userID uuid.UUID, lat, lng, radiusKm float64, limit, offset int) ([]models.FeedContent, int64, error) {
	if s.contentClient == nil {
		return nil, 0, errutil.ErrInternal
	}
	items, total, err := s.contentClient.GetContentsByLocation(ctx, lat, lng, radiusKm, limit, offset)
	if err != nil {
		return nil, 0, err
	}
	out, err := s.contentItemsToFeed(ctx, userID, items, false)
	if err != nil {
		return nil, 0, err
	}
	return out, total, nil
}

// SearchContent returns content matching the query from content-service.
func (s *FeedService) SearchContent(ctx context.Context, userID uuid.UUID, query string, limit, offset int) ([]models.FeedContent, int64, error) {
	startedAt := time.Now()
	outcome := "ok"
	defer func() {
		observability.RecordSurfaceRequest("search_content", outcome, time.Since(startedAt))
	}()
	if s.contentClient == nil {
		outcome = "error"
		return nil, 0, errutil.ErrInternal
	}
	candidateLimit := searchCandidatePoolLimit(limit)
	items, _, err := s.contentClient.SearchContents(ctx, query, candidateLimit, 0)
	if err != nil {
		outcome = "error"
		return nil, 0, err
	}
	out, err := s.contentItemsToFeed(ctx, userID, items, false)
	if err != nil {
		outcome = "error"
		return nil, 0, err
	}
	settings := s.loadFeedDiscoverySettings(ctx, userID)
	resolvedLoc, err := s.ResolveEffectiveViewerLocation(ctx, userID, nil)
	if err != nil {
		log.Printf("[location] search_effective_location_lookup_failed user_id=%s err=%v", userID, err)
		resolvedLoc = nil
	}
	observeSurfaceLocationState("search_content", resolvedLoc)
	rankingLoc := freshRankingLocation(resolvedLoc)
	hiddenContents, _ := s.feedRepo.GetHiddenHeroMediaAssetIDs(ctx, userID)
	hiddenCreators, _ := s.feedRepo.GetHiddenCreatorIDs(ctx, userID)
	out = s.filterFeedItems(out, hiddenContents, hiddenCreators, nil)
	s.applyViewerDistances(out, rankingLoc)
	out = s.applyGigRadiusPolicy(out, settings, rankingLoc)
	rerankOutcome := s.rerankCandidatesWithML(
		ctx,
		userID,
		feedv1.RankingSurface_RANKING_SURFACE_SEARCH_CONTENT,
		feedv1.FeedType_FEED_TYPE_UNSPECIFIED,
		out,
		settings,
		rankingLoc,
		candidateLimit,
		applyContentIDDedupOnly,
	)
	out = rerankOutcome.Items
	s.applyViewerDistances(out, rankingLoc)
	out = s.applyGigRadiusPolicy(out, settings, rankingLoc)
	out, err = s.filterBlockedFeedContents(ctx, userID, out)
	if err != nil {
		outcome = "error"
		return nil, 0, err
	}
	total := int64(len(out))
	if offset < 0 {
		offset = 0
	}
	if limit <= 0 {
		limit = len(out)
	}
	start := offset
	if start >= len(out) {
		observability.IncEmptySurfaceResult("search_content")
		return []models.FeedContent{}, total, nil
	}
	end := start + limit
	if end > len(out) {
		end = len(out)
	}
	result := append([]models.FeedContent(nil), out[start:end]...)
	if len(result) == 0 {
		observability.IncEmptySurfaceResult("search_content")
	}
	return result, total, nil
}

func (s *FeedService) GetDiscoverHome(ctx context.Context, userID uuid.UUID, loc *models.Location, gatewayGeoLoc *models.Location, requestedPageSize int) (*models.DiscoverHome, error) {
	startedAt := time.Now()
	outcome := "ok"
	defer func() {
		observability.RecordSurfaceRequest("discover_home", outcome, time.Since(startedAt))
	}()
	pageSize := normalizeDiscoverHomePageSize(requestedPageSize)
	settings := s.loadFeedDiscoverySettings(ctx, userID)
	resolvedLoc, err := s.ResolveEffectiveViewerLocationWithGatewayGeo(ctx, userID, loc, gatewayGeoLoc)
	if err != nil {
		log.Printf("[location] discover_home_effective_location_lookup_failed user_id=%s err=%v", userID, err)
		resolvedLoc = nil
	}
	observeSurfaceLocationState("discover_home", resolvedLoc)
	rankingLoc := freshRankingLocation(resolvedLoc)
	preciseLoc := preciseFreshRankingLocation(resolvedLoc)
	baseVariant := discoverHomeVariant(settings, resolvedLoc, pageSize)
	variant := rankerVariant(baseVariant, s.deterministicRankerVariant())
	if s.isMLEnabledForUser(feedv1.RankingSurface_RANKING_SURFACE_DISCOVER_HOME_GIGS, userID) {
		variant = rankerVariant(baseVariant, s.configuredMLRankerVariant())
	}
	if s.cache != nil {
		if cached, err := s.cache.GetDiscoverHome(ctx, userID, variant); err == nil && cached != nil {
			observability.RecordSurfaceCache("discover_home", rankerMetricLabel(variant), true)
			s.applyViewerDistancesToSections(cached.Sections, preciseLoc)
			if len(cached.Sections) == 0 {
				observability.IncEmptySurfaceResult("discover_home")
			}
			return cached, nil
		}
		observability.RecordSurfaceCache("discover_home", rankerMetricLabel(variant), false)
	}

	home, ranker, err := s.buildDiscoverHome(ctx, userID, settings, resolvedLoc, rankingLoc, preciseLoc, pageSize)
	if err != nil {
		outcome = "error"
		return nil, err
	}
	if s.cache != nil {
		if ranker == s.fallbackRankerVariant() {
			fallbackVariant := rankerVariant(baseVariant, ranker)
			if cachedFallback, cacheErr := s.cache.GetDiscoverHome(ctx, userID, fallbackVariant); cacheErr == nil && cachedFallback != nil {
				observability.RecordSurfaceCache("discover_home", rankerMetricLabel(fallbackVariant), true)
				s.applyViewerDistancesToSections(cachedFallback.Sections, preciseLoc)
				if len(cachedFallback.Sections) == 0 {
					observability.IncEmptySurfaceResult("discover_home")
				}
				return cachedFallback, nil
			}
			observability.RecordSurfaceCache("discover_home", rankerMetricLabel(fallbackVariant), false)
		}
		cacheTTL := discoverCacheTTL
		if ranker == s.fallbackRankerVariant() {
			cacheTTL = s.fallbackMLCacheTTL(cacheTTL)
		}
		if err := s.cache.SetDiscoverHome(ctx, userID, rankerVariant(baseVariant, ranker), home, cacheTTL); err != nil {
			log.Printf("Failed to cache discover home: %v", err)
		}
	}
	if len(home.Sections) == 0 {
		observability.IncEmptySurfaceResult("discover_home")
	}
	return home, nil
}

func (s *FeedService) GetDiscoverSection(ctx context.Context, userID uuid.UUID, sectionType string, loc *models.Location, gatewayGeoLoc *models.Location, page, pageSize int) (*models.DiscoverSectionPage, error) {
	startedAt := time.Now()
	outcome := "ok"
	defer func() {
		observability.RecordSurfaceRequest("discover_section", outcome, time.Since(startedAt))
	}()
	if !isSupportedDiscoverSectionType(sectionType) {
		outcome = "error"
		return nil, errutil.ErrInvalidInput
	}
	page, pageSize = normalizeDiscoverSectionPagination(page, pageSize)
	settings := s.loadFeedDiscoverySettings(ctx, userID)
	resolvedLoc, err := s.ResolveEffectiveViewerLocationWithGatewayGeo(ctx, userID, loc, gatewayGeoLoc)
	if err != nil {
		log.Printf("[location] discover_section_effective_location_lookup_failed user_id=%s section_type=%s err=%v", userID, sectionType, err)
		resolvedLoc = nil
	}
	observeSurfaceLocationState("discover_section", resolvedLoc)
	rankingLoc := freshRankingLocation(resolvedLoc)
	preciseLoc := preciseFreshRankingLocation(resolvedLoc)
	baseVariant := discoverSectionVariant(sectionType, settings, resolvedLoc, page, pageSize)
	variant := rankerVariant(baseVariant, s.deterministicRankerVariant())
	if s.isMLEnabledForUser(feedv1.RankingSurface_RANKING_SURFACE_DISCOVER_HOME_GIGS, userID) {
		variant = rankerVariant(baseVariant, s.configuredMLRankerVariant())
	}
	if s.cache != nil {
		if cached, err := s.cache.GetDiscoverSection(ctx, userID, variant); err == nil && cached != nil {
			observability.RecordSurfaceCache("discover_section", rankerMetricLabel(variant), true)
			s.applyViewerDistances(cached.Section.FeedItems, preciseLoc)
			if len(cached.Section.FeedItems) == 0 && len(cached.Section.Creators) == 0 && len(cached.Section.Hashtags) == 0 {
				observability.IncEmptySurfaceResult("discover_section")
			}
			return cached, nil
		}
		observability.RecordSurfaceCache("discover_section", rankerMetricLabel(variant), false)
	}

	sectionPage, ranker, err := s.buildDiscoverSectionPage(ctx, userID, sectionType, settings, resolvedLoc, rankingLoc, preciseLoc, page, pageSize)
	if err != nil {
		outcome = "error"
		return nil, err
	}
	if s.cache != nil {
		if ranker == s.fallbackRankerVariant() {
			fallbackVariant := rankerVariant(baseVariant, ranker)
			if cachedFallback, cacheErr := s.cache.GetDiscoverSection(ctx, userID, fallbackVariant); cacheErr == nil && cachedFallback != nil {
				observability.RecordSurfaceCache("discover_section", rankerMetricLabel(fallbackVariant), true)
				s.applyViewerDistances(cachedFallback.Section.FeedItems, preciseLoc)
				if len(cachedFallback.Section.FeedItems) == 0 && len(cachedFallback.Section.Creators) == 0 && len(cachedFallback.Section.Hashtags) == 0 {
					observability.IncEmptySurfaceResult("discover_section")
				}
				return cachedFallback, nil
			}
			observability.RecordSurfaceCache("discover_section", rankerMetricLabel(fallbackVariant), false)
		}
		cacheTTL := discoverCacheTTL
		if ranker == s.fallbackRankerVariant() {
			cacheTTL = s.fallbackMLCacheTTL(cacheTTL)
		}
		if err := s.cache.SetDiscoverSection(ctx, userID, rankerVariant(baseVariant, ranker), sectionPage, cacheTTL); err != nil {
			log.Printf("Failed to cache discover section: %v", err)
		}
	}
	if len(sectionPage.Section.FeedItems) == 0 && len(sectionPage.Section.Creators) == 0 && len(sectionPage.Section.Hashtags) == 0 {
		observability.IncEmptySurfaceResult("discover_section")
	}
	return sectionPage, nil
}

func (s *FeedService) buildDiscoverHome(
	ctx context.Context,
	userID uuid.UUID,
	settings models.FeedDiscoverySettings,
	resolvedLoc *ResolvedViewerLocation,
	rankingLoc *models.Location,
	preciseLoc *models.Location,
	requestedPageSize int,
) (*models.DiscoverHome, string, error) {
	policySettings := locationPolicySettings(settings, resolvedLoc)
	candidates, err := s.loadDiscoverCandidates(ctx, userID, rankingLoc, policySettings, discoverCandidatePoolLimit(discoverRecommendedLimit+discoverVideosLimit))
	if err != nil {
		return nil, "", err
	}

	sections := make([]models.DiscoverSection, 0, 4)
	seenContentIDs := make(map[string]struct{})
	ranker := s.deterministicRankerVariant()

	if section, _ := s.buildRecommendedDiscoverSection(ctx, userID, candidates, seenContentIDs, rankingLoc, discoverHomeLimit(requestedPageSize, discoverRecommendedLimit)); len(section.FeedItems) > 0 {
		rerankOutcome := s.rerankDiscoverSectionItems(ctx, userID, section.Type, section.FeedItems, policySettings, preciseLoc)
		section.FeedItems = rerankOutcome.Items
		ranker = mergeRankerVariants(ranker, rerankOutcome.Ranker)
		sections = append(sections, section)
	}

	videosLimit := discoverHomeLimit(requestedPageSize, discoverVideosLimit)
	videosSection, _ := s.buildVideosDiscoverSection(ctx, userID, candidates, seenContentIDs, rankingLoc, videosLimit)
	videosSection = s.fillDiscoverVideosSection(ctx, userID, videosSection, candidates, rankingLoc, videosLimit)
	if len(videosSection.FeedItems) > 0 {
		rerankOutcome := s.rerankDiscoverSectionItems(ctx, userID, videosSection.Type, videosSection.FeedItems, policySettings, preciseLoc)
		videosSection.FeedItems = rerankOutcome.Items
		ranker = mergeRankerVariants(ranker, rerankOutcome.Ranker)
		sections = append(sections, videosSection)
	}

	peopleSection, _ := s.buildPeopleDiscoverSection(ctx, userID, candidates, discoverHomeLimit(requestedPageSize, discoverPeopleLimit))
	if len(peopleSection.Creators) > 0 {
		sections = append(sections, peopleSection)
	}

	topicsSection, _ := s.buildTopicsDiscoverSection(ctx, candidates, discoverHomeLimit(requestedPageSize, discoverTopicsLimit))
	if len(topicsSection.Hashtags) > 0 || len(topicsSection.SearchQueries) > 0 {
		sections = append(sections, topicsSection)
	}

	s.applyViewerDistancesToSections(sections, preciseLoc)
	return &models.DiscoverHome{
		Sections: sections,
		Notice:   discoverNoticeForContext(settings, resolvedLoc, false),
	}, ranker, nil
}

func (s *FeedService) buildDiscoverSectionPage(
	ctx context.Context,
	userID uuid.UUID,
	sectionType string,
	settings models.FeedDiscoverySettings,
	resolvedLoc *ResolvedViewerLocation,
	rankingLoc *models.Location,
	preciseLoc *models.Location,
	page, pageSize int,
) (*models.DiscoverSectionPage, string, error) {
	policySettings := locationPolicySettings(settings, resolvedLoc)
	candidates, err := s.loadDiscoverCandidates(ctx, userID, rankingLoc, policySettings, discoverCandidatePoolLimit(page*pageSize))
	if err != nil {
		return nil, "", err
	}

	var (
		section  models.DiscoverSection
		total    int64
		noNearby bool
	)

	switch sectionType {
	case models.DiscoverSectionRecommended:
		section, total = s.buildRecommendedDiscoverSection(ctx, userID, candidates, nil, rankingLoc, page*pageSize)
	case models.DiscoverSectionUrgentGigs:
		section, total = buildUrgentDiscoverSection(candidates, nil, page*pageSize)
	case models.DiscoverSectionNearbyGigs:
		section, total = buildNearbyDiscoverSection(candidates, nil, preciseLoc, settings.GigRadiusKm, page*pageSize)
		noNearby = total == 0 && preciseLoc != nil
	case models.DiscoverSectionRemoteAndHybridGigs:
		section, total = buildRemoteHybridDiscoverSection(candidates, nil, page*pageSize)
	case models.DiscoverSectionVideos:
		section, total = s.buildVideosDiscoverSection(ctx, userID, candidates, nil, rankingLoc, page*pageSize)
	case models.DiscoverSectionPeople:
		section, total = s.buildPeopleDiscoverSection(ctx, userID, candidates, page*pageSize)
	case models.DiscoverSectionTopics:
		section, total = s.buildTopicsDiscoverSection(ctx, candidates, page*pageSize)
	default:
		return nil, "", errutil.ErrInvalidInput
	}
	ranker := s.deterministicRankerVariant()
	if len(section.FeedItems) > 0 {
		rerankOutcome := s.rerankDiscoverSectionItems(ctx, userID, section.Type, section.FeedItems, policySettings, preciseLoc)
		section.FeedItems = rerankOutcome.Items
		ranker = mergeRankerVariants(ranker, rerankOutcome.Ranker)
	}
	s.applyViewerDistances(section.FeedItems, preciseLoc)

	pagedSection := paginateDiscoverSection(section, page, pageSize)
	pagedSection.HasMore = section.HasMore

	return &models.DiscoverSectionPage{
		Section: pagedSection,
		Total:   total,
		Notice:  discoverNoticeForContext(settings, resolvedLoc, noNearby),
	}, ranker, nil
}

func (s *FeedService) loadDiscoverCandidates(
	ctx context.Context,
	userID uuid.UUID,
	rankingLoc *models.Location,
	settings models.FeedDiscoverySettings,
	candidateLimit int,
) ([]models.FeedContent, error) {
	candidateIDs, err := s.collectDiscoverCandidateIDs(
		ctx,
		rankingLoc,
		settings,
		candidateLimit,
	)
	if err != nil {
		return nil, err
	}
	requester := &userID
	candidates, err := s.batchGetFeedContentsByContentIDs(ctx, candidateIDs, requester)
	if err != nil {
		return nil, err
	}
	hiddenContents, _ := s.feedRepo.GetHiddenHeroMediaAssetIDs(ctx, userID)
	hiddenCreators, _ := s.feedRepo.GetHiddenCreatorIDs(ctx, userID)
	candidates = s.filterFeedItems(candidates, hiddenContents, hiddenCreators, nil)
	s.applyViewerDistances(candidates, rankingLoc)
	return s.applyGigRadiusPolicy(candidates, settings, rankingLoc), nil
}

func (s *FeedService) collectDiscoverCandidateIDs(
	ctx context.Context,
	rankingLoc *models.Location,
	settings models.FeedDiscoverySettings,
	limit int,
) ([]string, error) {
	limit = maxInt(limit, 1)
	seedRadiusKm := s.candidateSeedRadiusKm(settings)
	orderedIDs := make([]string, 0, limit*3)
	seen := make(map[string]struct{}, limit*3)

	if s.gigClient != nil && rankingLoc != nil {
		priorityGigs, err := s.gigClient.ListPriorityGigCandidates(
			ctx,
			rankingLoc.Latitude,
			rankingLoc.Longitude,
			seedRadiusKm,
			priorityCandidateSeedLimit(limit),
		)
		if err != nil {
			log.Printf("Discover: failed to load priority gig candidates: %v", err)
		} else {
			appendGigCandidateIDs(&orderedIDs, seen, priorityGigs)
		}
	}

	if s.contentScoreRepo != nil && rankingLoc != nil {
		scores, err := s.contentScoreRepo.GetNearbyContents(
			ctx,
			rankingLoc.Latitude,
			rankingLoc.Longitude,
			seedRadiusKm,
			limit,
		)
		if err != nil {
			log.Printf("Discover: failed to get nearby candidates: %v", err)
		} else {
			appendScoreCandidateIDs(&orderedIDs, seen, scores)
		}
	}

	if s.contentScoreRepo != nil {
		top, err := s.contentScoreRepo.GetTopContentsByQuality(ctx, limit)
		if err != nil {
			log.Printf("Discover: failed to get quality candidates: %v", err)
		} else {
			appendScoreCandidateIDs(&orderedIDs, seen, top)
		}
	}

	trending, err := s.feedRepo.GetTrendingContents(ctx, models.TrendingPeriodDaily, "", limit, 0)
	if err != nil {
		log.Printf("Discover: failed to get trending candidates: %v", err)
	} else {
		for _, item := range trending {
			appendUniqueCandidateID(&orderedIDs, seen, item.ContentID.String())
		}
	}

	return orderedIDs, nil
}

func buildUrgentDiscoverSection(candidates []models.FeedContent, seen map[string]struct{}, limit int) (models.DiscoverSection, int64) {
	items := make([]models.FeedContent, 0, len(candidates))
	for _, candidate := range candidates {
		if candidate.GigSummary == nil || !strings.EqualFold(candidate.ContentType, "gig_post") {
			continue
		}
		if strings.TrimSpace(candidate.GigSummary.Urgency) != "urgent" {
			continue
		}
		if seen != nil {
			if _, exists := seen[candidate.ContentID]; exists {
				continue
			}
		}
		items = append(items, candidate)
	}
	sort.Slice(items, func(i, j int) bool {
		return compareByDistanceRecency(items[i], items[j])
	})
	total := int64(len(items))
	if limit > 0 && len(items) > limit {
		items = items[:limit]
	}
	markSeenContentIDs(seen, items)
	return models.DiscoverSection{
		Type:      models.DiscoverSectionUrgentGigs,
		Title:     "Urgent Gigs",
		HasMore:   total > int64(len(items)),
		FeedItems: items,
	}, total
}

func buildNearbyDiscoverSection(candidates []models.FeedContent, seen map[string]struct{}, rankingLoc *models.Location, radiusKm int32, limit int) (models.DiscoverSection, int64) {
	if rankingLoc == nil {
		return models.DiscoverSection{
			Type:  models.DiscoverSectionNearbyGigs,
			Title: "Nearby Gigs",
		}, 0
	}
	maxDistanceKm := float64(radiusKm)
	if maxDistanceKm <= 0 {
		maxDistanceKm = float64(defaultGigRadiusKm)
	}

	items := make([]models.FeedContent, 0, len(candidates))
	for _, candidate := range candidates {
		if normalizedGigType(candidate.GigSummary) != gigTypeOnsite {
			continue
		}
		if candidate.Location == nil || candidate.DistanceKm > maxDistanceKm {
			continue
		}
		if seen != nil {
			if _, exists := seen[candidate.ContentID]; exists {
				continue
			}
		}
		items = append(items, candidate)
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].DistanceKm != items[j].DistanceKm {
			return items[i].DistanceKm < items[j].DistanceKm
		}
		return items[j].CreatedAt.After(items[i].CreatedAt)
	})
	total := int64(len(items))
	if limit > 0 && len(items) > limit {
		items = items[:limit]
	}
	markSeenContentIDs(seen, items)
	return models.DiscoverSection{
		Type:      models.DiscoverSectionNearbyGigs,
		Title:     "Nearby Gigs",
		HasMore:   total > int64(len(items)),
		FeedItems: items,
	}, total
}

func buildRemoteHybridDiscoverSection(candidates []models.FeedContent, seen map[string]struct{}, limit int) (models.DiscoverSection, int64) {
	items := make([]models.FeedContent, 0, len(candidates))
	for _, candidate := range candidates {
		switch normalizedGigType(candidate.GigSummary) {
		case gigTypeRemote, gigTypeHybrid:
			if seen != nil {
				if _, exists := seen[candidate.ContentID]; exists {
					continue
				}
			}
			items = append(items, candidate)
		}
	}
	sort.Slice(items, func(i, j int) bool {
		return compareByRecencyEngagement(items[i], items[j])
	})
	total := int64(len(items))
	if limit > 0 && len(items) > limit {
		items = items[:limit]
	}
	markSeenContentIDs(seen, items)
	return models.DiscoverSection{
		Type:      models.DiscoverSectionRemoteAndHybridGigs,
		Title:     "Remote & Hybrid",
		HasMore:   total > int64(len(items)),
		FeedItems: items,
	}, total
}

func (s *FeedService) buildRecommendedDiscoverSection(ctx context.Context, userID uuid.UUID, candidates []models.FeedContent, seen map[string]struct{}, rankingLoc *models.Location, limit int) (models.DiscoverSection, int64) {
	items := make([]models.FeedContent, 0, len(candidates))
	for _, candidate := range candidates {
		if !isDiscoverMediaCandidate(candidate) {
			continue
		}
		if seen != nil {
			if _, exists := seen[candidate.ContentID]; exists {
				continue
			}
		}
		items = append(items, candidate)
	}
	items = append([]models.FeedContent(nil), items...)
	items = s.rankFeedItems(ctx, items, userID, rankingLoc, nil)
	total := int64(len(items))
	if limit > 0 && len(items) > limit {
		items = items[:limit]
	}
	markSeenContentIDs(seen, items)
	return models.DiscoverSection{
		Type:      models.DiscoverSectionRecommended,
		Title:     "Recommended",
		HasMore:   total > int64(len(items)),
		FeedItems: items,
	}, total
}

func (s *FeedService) buildVideosDiscoverSection(ctx context.Context, userID uuid.UUID, candidates []models.FeedContent, seen map[string]struct{}, rankingLoc *models.Location, limit int) (models.DiscoverSection, int64) {
	items := make([]models.FeedContent, 0, len(candidates))
	for _, candidate := range candidates {
		if !isDiscoverMediaCandidate(candidate) {
			continue
		}
		if seen != nil {
			if _, exists := seen[candidate.ContentID]; exists {
				continue
			}
		}
		items = append(items, candidate)
	}
	items = append([]models.FeedContent(nil), items...)
	items = s.rankFeedItems(ctx, items, userID, rankingLoc, nil)
	total := int64(len(items))
	if limit > 0 && len(items) > limit {
		items = items[:limit]
	}
	markSeenContentIDs(seen, items)
	return models.DiscoverSection{
		Type:      models.DiscoverSectionVideos,
		Title:     "Videos",
		HasMore:   total > int64(len(items)),
		FeedItems: items,
	}, total
}

func (s *FeedService) fillDiscoverVideosSection(ctx context.Context, userID uuid.UUID, section models.DiscoverSection, candidates []models.FeedContent, rankingLoc *models.Location, limit int) models.DiscoverSection {
	if limit <= 0 || len(section.FeedItems) >= limit {
		return section
	}

	existing := make(map[string]struct{}, len(section.FeedItems))
	for _, item := range section.FeedItems {
		key := discoverFeedContentKey(item)
		if key == "" {
			continue
		}
		existing[key] = struct{}{}
	}

	totalMediaCandidates := 0
	fallback := make([]models.FeedContent, 0, len(candidates))
	for _, candidate := range candidates {
		if !isDiscoverMediaCandidate(candidate) {
			continue
		}
		totalMediaCandidates++
		key := discoverFeedContentKey(candidate)
		if key != "" {
			if _, exists := existing[key]; exists {
				continue
			}
		}
		fallback = append(fallback, candidate)
	}
	if len(fallback) == 0 {
		return section
	}

	fallback = append([]models.FeedContent(nil), fallback...)
	fallback = s.rankFeedItems(ctx, fallback, userID, rankingLoc, nil)
	remaining := limit - len(section.FeedItems)
	if len(fallback) > remaining {
		fallback = fallback[:remaining]
	}
	section.FeedItems = append(section.FeedItems, fallback...)
	section.HasMore = totalMediaCandidates > len(section.FeedItems)
	return section
}

func discoverFeedContentKey(item models.FeedContent) string {
	if strings.TrimSpace(item.ContentID) != "" {
		return strings.TrimSpace(item.ContentID)
	}
	if item.HeroMediaAssetID != uuid.Nil {
		return item.HeroMediaAssetID.String()
	}
	return ""
}

func (s *FeedService) buildPeopleDiscoverSection(ctx context.Context, viewerID uuid.UUID, candidates []models.FeedContent, limit int) (models.DiscoverSection, int64) {
	type creatorAggregate struct {
		summary   *models.CreatorSummary
		score     float64
		creatorID uuid.UUID
	}
	aggregates := make(map[uuid.UUID]*creatorAggregate)
	for _, candidate := range candidates {
		if candidate.Creator == nil || candidate.Creator.ID == uuid.Nil || candidate.Creator.ID == viewerID {
			continue
		}
		entry := aggregates[candidate.Creator.ID]
		if entry == nil {
			summary := *candidate.Creator
			entry = &creatorAggregate{summary: &summary, creatorID: candidate.Creator.ID}
			aggregates[candidate.Creator.ID] = entry
		}
		entry.score += engagementScore(candidate) + recencyBoost(candidate)
	}
	items := make([]creatorAggregate, 0, len(aggregates))
	for _, entry := range aggregates {
		items = append(items, *entry)
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].score != items[j].score {
			return items[i].score > items[j].score
		}
		return strings.Compare(items[i].summary.Username, items[j].summary.Username) < 0
	})
	total := int64(len(items))
	if limit > 0 && len(items) > limit {
		items = items[:limit]
	}
	if len(items) > 0 && s.userClient != nil {
		creatorIDs := make([]uuid.UUID, 0, len(items))
		for _, item := range items {
			if item.creatorID == uuid.Nil {
				continue
			}
			creatorIDs = append(creatorIDs, item.creatorID)
		}
		if len(creatorIDs) > 0 {
			if refreshed, err := s.userClient.GetUsersBatch(ctx, creatorIDs); err != nil {
				log.Printf("Discover: failed to refresh creator summaries: %v", err)
			} else {
				for i := range items {
					if summary := refreshed[items[i].creatorID]; summary != nil {
						items[i].summary.Username = summary.Username
						items[i].summary.DisplayName = summary.DisplayName
						items[i].summary.AvatarURL = summary.AvatarURL
					}
				}
			}

			relationships := s.resolveDiscoverFollowRelationships(ctx, viewerID, creatorIDs)
			for i := range items {
				rel := relationships[items[i].creatorID]
				items[i].summary.IsFollowing = rel.IsFollowing
				items[i].summary.FollowsViewer = rel.FollowsViewer
			}
		}
	}
	creators := make([]models.CreatorSummary, 0, len(items))
	for _, item := range items {
		creators = append(creators, *item.summary)
	}
	return models.DiscoverSection{
		Type:     models.DiscoverSectionPeople,
		Title:    "People",
		HasMore:  total > int64(len(creators)),
		Creators: creators,
	}, total
}

func (s *FeedService) buildTopicsDiscoverSection(ctx context.Context, candidates []models.FeedContent, limit int) (models.DiscoverSection, int64) {
	type hashtagAggregate struct {
		name  string
		score float64
		count int64
	}
	aggregates := make(map[string]*hashtagAggregate)
	for _, candidate := range candidates {
		localSeen := make(map[string]struct{}, len(candidate.Hashtags))
		for _, rawTag := range candidate.Hashtags {
			tag := strings.TrimSpace(strings.ToLower(rawTag))
			if tag == "" {
				continue
			}
			if _, exists := localSeen[tag]; exists {
				continue
			}
			localSeen[tag] = struct{}{}
			entry := aggregates[tag]
			if entry == nil {
				entry = &hashtagAggregate{name: tag}
				aggregates[tag] = entry
			}
			entry.count++
			entry.score += 1 + engagementScore(candidate)
		}
	}
	items := make([]hashtagAggregate, 0, len(aggregates))
	for _, entry := range aggregates {
		if entry.count < 2 {
			continue
		}
		items = append(items, *entry)
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].score != items[j].score {
			return items[i].score > items[j].score
		}
		return strings.Compare(items[i].name, items[j].name) < 0
	})
	hashtagTotal := int64(len(items))
	if limit > 0 && len(items) > limit {
		items = items[:limit]
	}
	hashtags := make([]models.HashtagSummary, 0, len(items))
	for _, item := range items {
		hashtags = append(hashtags, models.HashtagSummary{
			ID:       uuid.NewSHA1(uuid.NameSpaceURL, []byte(item.name)).String(),
			Name:     item.name,
			UseCount: item.count,
		})
	}
	searchQueries, searchTotal := s.loadTrendingSearchQueries(ctx, limit)
	total := hashtagTotal
	if searchTotal > total {
		total = searchTotal
	}
	return models.DiscoverSection{
		Type:          models.DiscoverSectionTopics,
		Title:         "Topics",
		HasMore:       hashtagTotal > int64(len(hashtags)) || searchTotal > int64(len(searchQueries)),
		Hashtags:      hashtags,
		SearchQueries: searchQueries,
	}, total
}

func (s *FeedService) loadTrendingSearchQueries(ctx context.Context, limit int) ([]models.SearchQuerySummary, int64) {
	if s.searchClient == nil {
		return []models.SearchQuerySummary{}, 0
	}
	queryLimit := limit
	if queryLimit <= 0 {
		queryLimit = discoverTopicSearchesLimit
	}
	searches, err := s.searchClient.GetPopularSearches(ctx, int32(queryLimit))
	if err != nil {
		log.Printf("Discover: failed to load trending search queries: %v", err)
		return []models.SearchQuerySummary{}, 0
	}
	if searches == nil {
		return []models.SearchQuerySummary{}, 0
	}
	return searches.Searches, searches.Total
}

func (s *FeedService) resolveDiscoverFollowRelationships(ctx context.Context, viewerID uuid.UUID, creatorIDs []uuid.UUID) map[uuid.UUID]userclient.FollowRelationship {
	relationships := make(map[uuid.UUID]userclient.FollowRelationship, len(creatorIDs))
	if viewerID == uuid.Nil || s.userClient == nil || len(creatorIDs) == 0 {
		return relationships
	}
	for _, creatorID := range creatorIDs {
		if creatorID == uuid.Nil {
			continue
		}
		relationships[creatorID] = userclient.FollowRelationship{UserID: creatorID}
	}
	loaded, err := s.userClient.BatchGetFollowRelationships(ctx, viewerID, creatorIDs)
	if err != nil {
		log.Printf("Discover: failed to load follow relationships: %v", err)
		return relationships
	}
	for creatorID, rel := range loaded {
		relationships[creatorID] = rel
	}
	return relationships
}

func isDiscoverMediaCandidate(candidate models.FeedContent) bool {
	switch strings.ToLower(strings.TrimSpace(candidate.ContentType)) {
	case "video_post", "gig_post":
		return true
	default:
		return candidate.GigSummary != nil
	}
}

func paginateDiscoverSection(section models.DiscoverSection, page, pageSize int) models.DiscoverSection {
	switch section.Type {
	case models.DiscoverSectionPeople:
		section.Creators = paginateCreators(section.Creators, page, pageSize)
	case models.DiscoverSectionTopics:
		section.Hashtags = paginateHashtags(section.Hashtags, page, pageSize)
		section.SearchQueries = paginateSearchQueries(section.SearchQueries, page, pageSize)
	default:
		section.FeedItems = paginateFeedItems(section.FeedItems, page, pageSize)
	}
	return section
}

// GetBookmarkFeed returns FeedContents for the user's bookmarks (Saved tab).
func (s *FeedService) GetBookmarkFeed(ctx context.Context, userID uuid.UUID, page, pageSize int, collectionID *string) ([]models.FeedContent, int64, error) {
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
	contentIDs := make([]string, 0, len(items))
	for i, item := range items {
		if items[i].ContentID != "" {
			contentIDs = append(contentIDs, item.ContentID)
		}
	}
	requester := &userID
	out, err := s.batchGetFeedContentsByContentIDs(ctx, contentIDs, requester)
	if err != nil {
		return nil, 0, err
	}
	return out, total, nil
}

// GetGigPostedFeed returns FeedContents for gigs posted by creatorID (Gigs Posted tab).
func (s *FeedService) GetGigPostedFeed(ctx context.Context, creatorID, requestingUserID uuid.UUID, page, pageSize int, statusFilter string) ([]models.FeedContent, int64, error) {
	if s.gigClient == nil {
		return nil, 0, errutil.ErrInternal
	}
	gigs, total, err := s.gigClient.ListMyPostedGigs(ctx, creatorID, statusFilter, page, pageSize)
	if err != nil {
		return nil, 0, err
	}
	if len(gigs) == 0 {
		return nil, total, nil
	}
	contentIDs := make([]string, 0, len(gigs))
	for _, j := range gigs {
		if j == nil || j.ContentId == "" {
			continue
		}
		contentIDs = append(contentIDs, j.ContentId)
	}
	if len(contentIDs) == 0 {
		return nil, total, nil
	}
	requester := &requestingUserID
	out, err := s.batchGetFeedContentsByContentIDs(ctx, contentIDs, requester)
	if err != nil {
		return nil, 0, err
	}
	return out, total, nil
}

// GetGigDoneFeed returns FeedContents for gigs completed by userID as the hired pro on someone else's gig (Gigs Done tab).
func (s *FeedService) GetGigDoneFeed(ctx context.Context, userID, requestingUserID uuid.UUID, page, pageSize int, statusFilter string) ([]models.FeedContent, int64, error) {
	if s.gigClient == nil {
		return nil, 0, errutil.ErrInternal
	}
	gigs, total, err := s.gigClient.ListCompletedGigsAsPro(ctx, userID, page, pageSize)
	if err != nil {
		return nil, 0, err
	}
	if len(gigs) == 0 {
		return nil, total, nil
	}
	contentIDs := make([]string, 0, len(gigs))
	for _, gig := range gigs {
		if gig == nil || gig.ContentId == "" {
			continue
		}
		contentIDs = append(contentIDs, gig.ContentId)
	}
	if len(contentIDs) == 0 {
		return nil, total, nil
	}
	requester := &requestingUserID
	out, err := s.batchGetFeedContentsByContentIDs(ctx, contentIDs, requester)
	if err != nil {
		return nil, 0, err
	}
	out = filterPlayablePublicFeedContents(out)
	return out, total, nil
}

// SearchHashtags returns hashtags matching the query from content-service.
func (s *FeedService) SearchHashtags(ctx context.Context, query string, limit int32) ([]*contentv1.HashtagSummary, int64, error) {
	if s.contentClient == nil {
		return nil, 0, errutil.ErrInternal
	}
	return s.contentClient.SearchHashtags(ctx, query, limit)
}

// UpdateUserLocation updates user's location
func (s *FeedService) UpdateUserLocation(ctx context.Context, userID uuid.UUID, loc *models.Location) error {
	log.Printf("[location] location_update_requests user_id=%s", userID)
	loc = sanitizeLocation(loc)
	if !isValidLocation(loc) {
		log.Printf("[location] location_update_invalid user_id=%s", userID)
		return errutil.ErrInvalidLocation
	}
	now := s.timeNow()

	current, err := s.loadAcceptedUserLocation(ctx, userID)
	if err != nil {
		return errutil.WrapError(err, "failed to load current location")
	}

	shouldPersist, reason := shouldAcceptLocationUpdate(now, current, loc)
	if !shouldPersist {
		log.Printf("[location] location_update_ignored_small_move user_id=%s reason=%s", userID, reason)
		return nil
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

	acceptedLoc := cloneLocation(loc)
	acceptedLoc.UpdatedAt = now

	// Cache location
	if err := s.cache.SetUserLocation(ctx, userID, acceptedLoc, viewerLocationCacheTTL); err != nil {
		log.Printf("[location] user_location_cache_write_failed user_id=%s err=%v", userID, err)
	}

	log.Printf("[location] location_update_accepted user_id=%s reason=%s", userID, reason)

	s.invalidateLocationSensitiveFeeds(ctx, userID)
	return nil
}

// MarkContentSeen marks content as seen.
func (s *FeedService) MarkContentSeen(ctx context.Context, userID uuid.UUID, contentID string, watchTimeMs int, watchPercentage float64) error {
	seen := &models.SeenContent{
		UserID:          userID,
		ContentID:       contentID,
		WatchTimeMs:     watchTimeMs,
		WatchPercentage: watchPercentage,
	}
	return s.feedRepo.MarkContentSeen(ctx, seen)
}

// BatchMarkContentSeen marks multiple content items as seen.
func (s *FeedService) BatchMarkContentSeen(ctx context.Context, items []models.SeenContent) (int, error) {
	if err := s.feedRepo.BatchMarkContentSeen(ctx, items); err != nil {
		return 0, err
	}
	return len(items), nil
}

// HideVideo hides content from the user's feeds.
func (s *FeedService) HideVideo(ctx context.Context, userID uuid.UUID, contentID, reason string) error {
	hidden := &models.HiddenContent{
		UserID:      userID,
		ContentType: models.ContentTypeContent,
		ContentID:   contentID,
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

// contentItemsToFeed converts content projections to feed items with interaction and creator enrichment.
func (s *FeedService) contentItemsToFeed(ctx context.Context, userID uuid.UUID, items []*contentv1.Content, includeOwnerFields bool) ([]models.FeedContent, error) {
	if len(items) == 0 {
		return nil, nil
	}
	out := make([]models.FeedContent, 0, len(items))
	for _, item := range items {
		if item == nil || item.GetContentId() == "" || item.GetHeroMedia() == nil || item.GetHeroMedia().GetMediaAssetId() == "" {
			continue
		}
		mediaID, err := uuid.Parse(item.GetHeroMedia().GetMediaAssetId())
		if err != nil {
			continue
		}
		fv := models.FeedContent{
			HeroMediaAssetID: mediaID,
		}
		s.applyContentProjection(&fv, item)
		if includeOwnerFields {
			fv.Visibility = contentVisibilityStringFromProto(item.GetVisibility())
			fv.HeroMediaStatus = strings.TrimSpace(item.GetHeroMedia().GetProcessingStatus())
		}
		out = append(out, fv)
	}
	out = s.canonicalizeFeedContents(ctx, out)
	var err error
	out, err = s.filterBlockedFeedContents(ctx, userID, out)
	if err != nil {
		return nil, err
	}
	s.enrichFeedContents(ctx, userID, out)
	return out, nil
}

func (s *FeedService) filterBlockedFeedContents(ctx context.Context, userID uuid.UUID, items []models.FeedContent) ([]models.FeedContent, error) {
	if userID == uuid.Nil || s.userClient == nil || len(items) == 0 {
		return items, nil
	}
	targetIDs := make([]uuid.UUID, 0, len(items))
	for _, item := range items {
		if item.CreatorID == uuid.Nil || item.CreatorID == userID {
			continue
		}
		targetIDs = append(targetIDs, item.CreatorID)
	}
	blockedMap, err := s.userClient.GetBlockedUserIDs(ctx, userID, targetIDs)
	if err != nil {
		log.Printf("Feed: failed to resolve blocked creators for %s: %v", userID, err)
		return nil, fmt.Errorf("resolve blocked creators: %w", err)
	}
	if len(blockedMap) == 0 {
		return items, nil
	}
	filtered := make([]models.FeedContent, 0, len(items))
	for _, item := range items {
		if item.CreatorID != uuid.Nil && blockedMap[item.CreatorID] {
			continue
		}
		filtered = append(filtered, item)
	}
	return filtered, nil
}

func (s *FeedService) isCreatorBlocked(ctx context.Context, viewerID, creatorID uuid.UUID) (bool, error) {
	if viewerID == uuid.Nil || creatorID == uuid.Nil || viewerID == creatorID || s.userClient == nil {
		return false, nil
	}
	blockedMap, err := s.userClient.GetBlockedUserIDs(ctx, viewerID, []uuid.UUID{creatorID})
	if err != nil {
		log.Printf("Feed: failed to resolve block status for viewer %s and creator %s: %v", viewerID, creatorID, err)
		return false, fmt.Errorf("resolve block status: %w", err)
	}
	return blockedMap[creatorID], nil
}

func (s *FeedService) canonicalizeFeedContents(ctx context.Context, videos []models.FeedContent) []models.FeedContent {
	if s.contentClient == nil || len(videos) == 0 {
		return videos
	}

	contentIDs := make([]string, 0, len(videos))
	seenContentIDs := make(map[string]struct{}, len(videos))
	mediaAssetIDs := make([]string, 0, len(videos))
	seenMediaAssetIDs := make(map[string]struct{}, len(videos))
	for i := range videos {
		contentID := strings.TrimSpace(videos[i].ContentID)
		if contentID != "" {
			if _, ok := seenContentIDs[contentID]; !ok {
				seenContentIDs[contentID] = struct{}{}
				contentIDs = append(contentIDs, contentID)
			}
			continue
		}
		mediaAssetID := strings.TrimSpace(videos[i].HeroMediaAssetID.String())
		if mediaAssetID == "" {
			continue
		}
		if _, ok := seenMediaAssetIDs[mediaAssetID]; ok {
			continue
		}
		seenMediaAssetIDs[mediaAssetID] = struct{}{}
		mediaAssetIDs = append(mediaAssetIDs, mediaAssetID)
	}

	contentsByID := map[string]*contentv1.Content{}
	if len(contentIDs) > 0 {
		items, err := s.contentClient.BatchGetContentsByIDs(ctx, contentIDs)
		if err != nil {
			log.Printf("Feed: failed to hydrate content by IDs: %v", err)
		} else {
			contentsByID = items
		}
	}

	contentsByMedia := map[string]*contentv1.Content{}
	if len(mediaAssetIDs) > 0 {
		items, err := s.contentClient.BatchGetContentsByHeroMediaAssetIDs(ctx, mediaAssetIDs)
		if err != nil {
			log.Printf("Feed: failed to canonicalize feed videos by media asset: %v", err)
		} else {
			contentsByMedia = items
		}
	}

	out := make([]models.FeedContent, 0, len(videos))
	for _, video := range videos {
		var content *contentv1.Content
		if contentID := strings.TrimSpace(video.ContentID); contentID != "" {
			content = contentsByID[contentID]
		}
		if content == nil && video.HeroMediaAssetID != uuid.Nil {
			content = contentsByMedia[video.HeroMediaAssetID.String()]
		}
		if content == nil {
			continue
		}
		s.applyContentProjection(&video, content)
		out = append(out, video)
	}
	return out
}

func (s *FeedService) applyContentProjection(video *models.FeedContent, content *contentv1.Content) {
	if video == nil || content == nil {
		return
	}
	video.ContentID = content.GetContentId()
	video.ContentType = contentTypeFromContentProto(content.GetContentType())
	video.VisibilityState = visibilityStateFromContentProto(content.GetState(), content.GetVisibility())
	if creatorID, err := uuid.Parse(content.GetCreatorId()); err == nil {
		video.CreatorID = creatorID
	}
	hero := content.GetHeroMedia()
	if hero != nil {
		if hero.GetMediaAssetId() != "" {
			if mediaID, err := uuid.Parse(hero.GetMediaAssetId()); err == nil {
				video.HeroMediaAssetID = mediaID
			}
		}
		if video.HeroMediaSummary == nil {
			video.HeroMediaSummary = &models.HeroMediaSummary{}
		}
		if hero.GetHlsUrl() != "" {
			video.HeroMediaSummary.HlsUrl = hero.GetHlsUrl()
		}
		if hero.GetThumbnailUrl() != "" {
			video.HeroMediaSummary.ThumbnailUrl = hero.GetThumbnailUrl()
		}
	}
	if body := content.GetBody(); strings.TrimSpace(body.GetDisplayText()) != "" || strings.TrimSpace(body.GetSourceText()) != "" {
		if video.HeroMediaSummary == nil {
			video.HeroMediaSummary = &models.HeroMediaSummary{}
		}
		video.HeroMediaSummary.Body = localizedDisplayText(body)
		video.HeroMediaSummary.BodyLocale = localizedDisplayLocale(body)
	}
	video.Hashtags = append(video.Hashtags[:0], content.GetHashtags()...)
	if location := content.GetLocation(); location != nil {
		video.Location = &models.Location{
			Latitude:  location.GetLatitude(),
			Longitude: location.GetLongitude(),
			PlaceName: location.GetPlaceName(),
		}
	}
	if content.GetGig() != nil {
		video.GigSummary = contentGigToSummary(content.GetGig())
	}
}

func contentGigToSummary(gig *contentv1.GigExtensionSummary) *models.GigSummary {
	if gig == nil {
		return nil
	}
	return &models.GigSummary{
		GigID:          gig.GetGigId(),
		Title:          localizedDisplayText(gig.GetTitle()),
		EstimatedPrice: gig.GetEstimatedPrice(),
		AcceptedPrice:  gig.GetAcceptedPrice(),
		Currency:       gig.GetCurrency(),
		GigStatus:      gig.GetGigStatus(),
		QuoteCount:     gig.GetQuoteCount(),
		LocationName:   gig.GetLocationName(),
		Urgency:        gigUrgencyString(gig.GetUrgency()),
	}
}

func contentTypeFromContentProto(v contentv1.ContentType) string {
	switch v {
	case contentv1.ContentType_CONTENT_TYPE_GIG_POST:
		return "gig_post"
	default:
		return "video_post"
	}
}

func visibilityStateFromContentProto(state contentv1.ContentState, visibility contentv1.ContentVisibility) string {
	switch state {
	case contentv1.ContentState_CONTENT_STATE_ARCHIVED:
		return "archived"
	case contentv1.ContentState_CONTENT_STATE_TOMBSTONED:
		return "tombstoned"
	case contentv1.ContentState_CONTENT_STATE_DRAFT:
		return "draft"
	}
	switch visibility {
	case contentv1.ContentVisibility_CONTENT_VISIBILITY_PRIVATE:
		return "private"
	case contentv1.ContentVisibility_CONTENT_VISIBILITY_HIDDEN:
		return "hidden"
	default:
		return "public"
	}
}

func contentVisibilityStringFromProto(visibility contentv1.ContentVisibility) string {
	switch visibility {
	case contentv1.ContentVisibility_CONTENT_VISIBILITY_PRIVATE:
		return "private"
	case contentv1.ContentVisibility_CONTENT_VISIBILITY_HIDDEN:
		return "hidden"
	default:
		return "public"
	}
}

// enrichFeedContents runs interaction state, creator, video summary, and gig summary enrichment on the slice in place.
func (s *FeedService) enrichFeedContents(ctx context.Context, userID uuid.UUID, videos []models.FeedContent) {
	canonical := s.canonicalizeFeedContents(ctx, videos)
	if len(canonical) == len(videos) {
		copy(videos, canonical)
	}
	s.enrichWithEngagementScores(ctx, videos)
	s.enrichWithInteractionState(ctx, userID, videos)
	s.enrichWithCreator(ctx, videos)
	s.enrichWithGigSummary(ctx, userID, videos)
}

func (s *FeedService) enrichWithEngagementScores(ctx context.Context, videos []models.FeedContent) {
	if s.contentScoreRepo == nil || len(videos) == 0 {
		return
	}
	contentIDs := make([]uuid.UUID, 0, len(videos))
	seen := make(map[uuid.UUID]struct{}, len(videos))
	for i := range videos {
		contentID, err := uuid.Parse(strings.TrimSpace(videos[i].ContentID))
		if err != nil {
			continue
		}
		if _, exists := seen[contentID]; exists {
			continue
		}
		seen[contentID] = struct{}{}
		contentIDs = append(contentIDs, contentID)
	}
	scores, err := s.contentScoreRepo.GetContentScores(ctx, contentIDs)
	if err != nil {
		log.Printf("Feed: failed to get content scores: %v", err)
		scores = make(map[uuid.UUID]*models.ContentScore, len(contentIDs))
	}
	s.backfillMissingEngagementScores(ctx, contentIDs, scores)
	for i := range videos {
		contentID, err := uuid.Parse(strings.TrimSpace(videos[i].ContentID))
		if err != nil {
			continue
		}
		score := scores[contentID]
		if score == nil {
			continue
		}
		if videos[i].CreatorID == uuid.Nil {
			videos[i].CreatorID = score.CreatorID
		}
		videos[i].ViewCount = score.ViewCount
		videos[i].LikeCount = score.LikeCount
		videos[i].CommentCount = score.CommentCount
		videos[i].ShareCount = score.ShareCount
		videos[i].BookmarkCount = score.BookmarkCount
		if videos[i].CreatedAt.IsZero() {
			videos[i].CreatedAt = score.CreatedAt
		}
		if videos[i].PublishedAt.IsZero() {
			videos[i].PublishedAt = score.CreatedAt
		}
	}
}

func (s *FeedService) backfillMissingEngagementScores(
	ctx context.Context,
	contentIDs []uuid.UUID,
	scores map[uuid.UUID]*models.ContentScore,
) {
	if s.interactionClient == nil || len(contentIDs) == 0 {
		return
	}

	missingContentIDs := missingContentScoreIDs(contentIDs, scores)
	if len(missingContentIDs) == 0 {
		return
	}

	contentIDStrings := make([]string, 0, len(missingContentIDs))
	for _, contentID := range missingContentIDs {
		contentIDStrings = append(contentIDStrings, contentID.String())
	}

	statsByContentID, err := s.interactionClient.BatchGetContentEngagementStats(ctx, contentIDStrings)
	if err != nil {
		log.Printf("Feed: failed to backfill engagement scores from interaction service: %v", err)
		return
	}

	for _, contentID := range missingContentIDs {
		stats := statsByContentID[contentID.String()]
		if stats == nil {
			continue
		}

		scores[contentID] = &models.ContentScore{
			ContentID:     contentID,
			ViewCount:     stats.ViewCount,
			LikeCount:     stats.LikeCount,
			CommentCount:  stats.CommentCount,
			ShareCount:    stats.ShareCount,
			BookmarkCount: stats.BookmarkCount,
		}

		if upsertErr := s.contentScoreRepo.UpsertEngagementCounts(
			ctx,
			contentID,
			stats.ViewCount,
			stats.LikeCount,
			stats.CommentCount,
			stats.ShareCount,
			stats.BookmarkCount,
		); upsertErr != nil {
			log.Printf("Feed: failed to backfill missing content_score row for %s: %v", contentID, upsertErr)
			continue
		}

		s.enqueueFallbackContentID(contentID)
	}
}

func missingContentScoreIDs(contentIDs []uuid.UUID, scores map[uuid.UUID]*models.ContentScore) []uuid.UUID {
	missing := make([]uuid.UUID, 0)
	for _, contentID := range contentIDs {
		if contentID == uuid.Nil {
			continue
		}
		if scores[contentID] != nil {
			continue
		}
		missing = append(missing, contentID)
	}
	return missing
}

// enrichWithInteractionState sets is_liked, is_bookmarked, is_following_creator, is_commented on videos using the interaction service.
func (s *FeedService) enrichWithInteractionState(ctx context.Context, userID uuid.UUID, videos []models.FeedContent) {
	if s.interactionClient == nil || !s.interactionEnabled || len(videos) == 0 || userID == uuid.Nil {
		return
	}
	contentIDs := make([]string, 0, len(videos))
	for i := range videos {
		if videos[i].ContentID == "" {
			continue
		}
		contentIDs = append(contentIDs, videos[i].ContentID)
	}
	states, err := s.interactionClient.BatchGetContentInteractionStates(ctx, userID, contentIDs)
	if err != nil {
		log.Printf("Feed: failed to get interaction states: %v", err)
		return
	}
	for i := range videos {
		if state, ok := states[videos[i].ContentID]; ok {
			videos[i].IsLiked = state.IsLiked
			videos[i].IsBookmarked = state.IsBookmarked
			videos[i].IsFollowingCreator = state.IsFollowingCreator
			videos[i].IsCommented = state.IsCommented
		}
	}
}

// enrichWithCreator attaches creator summaries from the user service (when userClient is set).
func (s *FeedService) enrichWithCreator(ctx context.Context, videos []models.FeedContent) {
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

// enrichWithGigSummary attaches gig summary data for content items that have an
// associated gig.
func (s *FeedService) enrichWithGigSummary(ctx context.Context, userID uuid.UUID, videos []models.FeedContent) {
	if s.gigClient == nil || len(videos) == 0 {
		return
	}
	contentIDs := make([]string, 0, len(videos))
	for i := range videos {
		if videos[i].ContentID != "" {
			contentIDs = append(contentIDs, videos[i].ContentID)
		}
	}
	gigs := s.fetchGigsByContentIDs(ctx, contentIDs)
	if len(gigs) == 0 {
		return
	}
	openGigIDs := make([]string, 0, len(gigs))
	for _, gig := range gigs {
		if gig != nil && gig.Id != "" && gig.Status == gigv1.GigStatus_GIG_STATUS_OPEN {
			openGigIDs = append(openGigIDs, gig.Id)
		}
	}
	quoteStates := map[string]*gigv1.QuoteStateByGig{}
	if userID != uuid.Nil && len(openGigIDs) > 0 {
		states, err := s.gigClient.BatchGetQuoteStatesByQuoter(ctx, openGigIDs, userID.String())
		if err != nil {
			log.Printf("Feed: failed to get quote states: %v", err)
		} else {
			quoteStates = states
		}
	}
	for i := range videos {
		if gig := gigs[videos[i].ContentID]; gig != nil {
			videos[i].ContentType = "gig_post"
			summary := gigProtoToSummary(gig)
			if summary != nil {
				if state := quoteStates[gig.Id]; state != nil {
					summary.HasQuote = state.HasQuote
					summary.MyQuoteID = state.QuoteId
				}
				isOpen := gig.Status == gigv1.GigStatus_GIG_STATUS_OPEN
				summary.CanQuote = isOpen && !summary.HasQuote
			}
			videos[i].GigSummary = summary
		}
	}
}

func filterPlayablePublicFeedContents(items []models.FeedContent) []models.FeedContent {
	if len(items) == 0 {
		return items
	}
	filtered := make([]models.FeedContent, 0, len(items))
	for _, item := range items {
		if item.VisibilityState != "public" {
			continue
		}
		if item.HeroMediaSummary == nil || strings.TrimSpace(item.HeroMediaSummary.HlsUrl) == "" {
			continue
		}
		filtered = append(filtered, item)
	}
	return filtered
}

// gigProtoToSummary converts a gig proto to feed model GigSummary.
func gigProtoToSummary(gig *gigv1.Gig) *models.GigSummary {
	if gig == nil {
		return nil
	}
	s := &models.GigSummary{
		GigID:          gig.Id,
		Title:          localizedDisplayText(gig.Title),
		EstimatedPrice: gig.EstimatedPrice,
		AcceptedPrice:  gig.AcceptedPrice,
		Currency:       gig.Currency,
		QuoteCount:     gig.TotalQuoteCount,
		LocationName:   gig.LocationName,
	}
	if gig.Status != gigv1.GigStatus_GIG_STATUS_UNSPECIFIED {
		s.GigStatus = gig.Status.String()
	}
	if gig.GigType != gigv1.GigType_GIG_TYPE_UNSPECIFIED {
		s.GigType = gigTypeString(gig.GigType)
	}
	if gig.Urgency != gigv1.GigUrgency_GIG_URGENCY_UNSPECIFIED {
		s.Urgency = gigUrgencyString(gig.Urgency)
	}
	return s
}

func localizedDisplayText(text *commonv1.LocalizedText) string {
	if text == nil {
		return ""
	}
	if display := strings.TrimSpace(text.GetDisplayText()); display != "" {
		return display
	}
	return strings.TrimSpace(text.GetSourceText())
}

func localizedDisplayLocale(text *commonv1.LocalizedText) string {
	if text == nil {
		return ""
	}
	if locale := strings.TrimSpace(text.GetDisplayLocale()); locale != "" {
		return locale
	}
	return strings.TrimSpace(text.GetSourceLocale())
}

// SharePreviewOutput is the aggregated share-preview payload for web/social (used by share-link-service).
type SharePreviewOutput struct {
	ThumbnailURL     string
	Body             string
	BodyLocale       string
	CreatorName      string
	CreatorAvatarURL string
	AppDeepLink      string
	LikeCount        int64
	CommentCount     int64
	ShareCount       int64
	Gig              *models.GigSummary
}

// batchGetFeedContentsByContentIDs builds FeedContent payloads for multiple content IDs using batched RPCs.
func (s *FeedService) batchGetFeedContentsByContentIDs(ctx context.Context, contentIDs []string, requestingUserID *uuid.UUID) ([]models.FeedContent, error) {
	if s.contentClient == nil || len(contentIDs) == 0 {
		return nil, nil
	}
	contents, err := s.contentClient.BatchGetContentsByIDs(ctx, contentIDs)
	if err != nil {
		return nil, err
	}
	if len(contents) == 0 {
		return nil, nil
	}
	orderedContents := make([]*contentv1.Content, 0, len(contentIDs))
	for _, contentID := range contentIDs {
		if content := contents[contentID]; content != nil {
			orderedContents = append(orderedContents, content)
		}
	}
	out := make([]models.FeedContent, 0, len(orderedContents))
	for _, content := range orderedContents {
		hero := content.GetHeroMedia()
		if hero == nil || hero.GetMediaAssetId() == "" {
			continue
		}
		videoID, err := uuid.Parse(hero.GetMediaAssetId())
		if err != nil {
			continue
		}
		fv := models.FeedContent{HeroMediaAssetID: videoID}
		s.applyContentProjection(&fv, content)
		out = append(out, fv)
	}
	userID := uuid.Nil
	if requestingUserID != nil {
		userID = *requestingUserID
	}
	out, err = s.filterBlockedFeedContents(ctx, userID, out)
	if err != nil {
		return nil, err
	}
	s.enrichWithEngagementScores(ctx, out)
	s.enrichWithCreator(ctx, out)
	s.enrichWithGigSummary(ctx, userID, out)
	s.enrichWithInteractionState(ctx, userID, out)
	return out, nil
}

// GetFeedContentByContentID builds a canonical FeedContent payload for a single content_id.
// It relies on content-service as the source of truth and enriches counts/creator/gig.
func (s *FeedService) GetFeedContentByContentID(ctx context.Context, contentID string, requestingUserID *uuid.UUID) (*models.FeedContent, error) {
	if s.contentClient == nil {
		return nil, errutil.ErrUnavailable
	}
	contents, err := s.contentClient.BatchGetContentsByIDs(ctx, []string{contentID})
	if err != nil {
		return nil, err
	}
	content := contents[contentID]
	if content == nil || content.GetHeroMedia() == nil || content.GetHeroMedia().GetMediaAssetId() == "" {
		return nil, errutil.ErrNotFound
	}
	if content.GetState() != contentv1.ContentState_CONTENT_STATE_LIVE || content.GetVisibility() != contentv1.ContentVisibility_CONTENT_VISIBILITY_PUBLIC {
		return nil, errutil.ErrNotFound
	}
	videoID, err := uuid.Parse(content.GetHeroMedia().GetMediaAssetId())
	if err != nil {
		return nil, errutil.ErrNotFound
	}
	if strings.TrimSpace(content.GetHeroMedia().GetHlsUrl()) == "" {
		return nil, errutil.ErrNotFound
	}
	out := &models.FeedContent{
		HeroMediaAssetID: videoID,
	}
	s.applyContentProjection(out, content)
	if requestingUserID != nil && *requestingUserID != uuid.Nil && out.CreatorID != uuid.Nil {
		blocked, err := s.isCreatorBlocked(ctx, *requestingUserID, out.CreatorID)
		if err != nil {
			return nil, err
		}
		if blocked {
			return nil, errutil.ErrNotFound
		}
	}
	contentUUID, parseErr := uuid.Parse(strings.TrimSpace(contentID))
	if parseErr != nil {
		return nil, errutil.ErrInvalidInput
	}
	score, _ := s.contentScoreRepo.GetContentScore(ctx, contentUUID)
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
		stats, statsErr := s.interactionClient.GetContentEngagementStats(ctx, contentID)
		if statsErr == nil && stats != nil {
			out.ViewCount = stats.ViewCount
			out.LikeCount = stats.LikeCount
			out.CommentCount = stats.CommentCount
			out.ShareCount = stats.ShareCount
			out.BookmarkCount = stats.BookmarkCount
			if upsertErr := s.contentScoreRepo.UpsertEngagementCounts(
				ctx,
				contentUUID,
				stats.ViewCount,
				stats.LikeCount,
				stats.CommentCount,
				stats.ShareCount,
				stats.BookmarkCount,
			); upsertErr != nil {
				log.Printf("Feed: failed to backfill missing content_score row for %s: %v", contentUUID, upsertErr)
			}
		}
		s.enqueueFallbackContentID(contentUUID)
	}
	if out.CreatorID != uuid.Nil && s.userClient != nil {
		summaries, _ := s.userClient.GetUsersBatch(ctx, []uuid.UUID{out.CreatorID})
		if c := summaries[out.CreatorID]; c != nil {
			out.Creator = c
		}
	}
	if s.gigClient != nil {
		gigs := s.fetchGigsByContentIDs(ctx, []string{contentID})
		if gig := gigs[contentID]; gig != nil {
			out.GigSummary = gigProtoToSummary(gig)
		}
	}
	if requestingUserID != nil && *requestingUserID != uuid.Nil {
		v := []models.FeedContent{*out}
		s.enrichWithInteractionState(ctx, *requestingUserID, v)
		*out = v[0]
	}
	return out, nil
}

func (s *FeedService) fetchGigsByContentIDs(ctx context.Context, contentIDs []string) map[string]*gigv1.Gig {
	if s.gigClient == nil || len(contentIDs) == 0 {
		return nil
	}
	gigs, err := s.gigClient.BatchGetGigsByContentIds(ctx, contentIDs)
	if err != nil {
		log.Printf("Feed: BatchGetGigsByContentIds failed: %v", err)
		return nil
	}
	return gigs
}

func (s *FeedService) enqueueFallbackContentID(contentID uuid.UUID) {
	s.backfillMu.Lock()
	defer s.backfillMu.Unlock()
	if s.fallbackContentIDs == nil {
		s.fallbackContentIDs = make(map[uuid.UUID]struct{})
	}
	maxQueueSize := 5000
	if s.config != nil && s.config.ProjectionFallbackQueueMax > 0 {
		maxQueueSize = s.config.ProjectionFallbackQueueMax
	}
	if len(s.fallbackContentIDs) >= maxQueueSize {
		return
	}
	s.fallbackContentIDs[contentID] = struct{}{}
}

func (s *FeedService) dequeueFallbackContentIDs(max int) []uuid.UUID {
	if max <= 0 {
		max = 100
	}
	s.backfillMu.Lock()
	defer s.backfillMu.Unlock()
	out := make([]uuid.UUID, 0, max)
	for id := range s.fallbackContentIDs {
		out = append(out, id)
		delete(s.fallbackContentIDs, id)
		if len(out) >= max {
			break
		}
	}
	return out
}

func (s *FeedService) projectionBackfillBatchSize(limit int) int {
	if limit > 0 {
		return limit
	}
	if s != nil && s.config != nil && s.config.ProjectionBackfillBatchSize > 0 {
		return s.config.ProjectionBackfillBatchSize
	}
	return 200
}

func mergeProjectionContentIDs(limit int, groups ...[]uuid.UUID) []uuid.UUID {
	if limit <= 0 {
		limit = 200
	}
	out := make([]uuid.UUID, 0, limit)
	seen := make(map[uuid.UUID]struct{}, limit)
	for _, group := range groups {
		for _, id := range group {
			if id == uuid.Nil {
				continue
			}
			if _, ok := seen[id]; ok {
				continue
			}
			seen[id] = struct{}{}
			out = append(out, id)
			if len(out) >= limit {
				return out
			}
		}
	}
	return out
}

func (s *FeedService) selectProjectionContentIDs(ctx context.Context, filter ProjectionReconcileFilter) ([]uuid.UUID, error) {
	limit := s.projectionBackfillBatchSize(filter.Limit)
	groups := make([][]uuid.UUID, 0, 3)
	if len(filter.ContentIDs) > 0 {
		groups = append(groups, filter.ContentIDs)
	}
	if filter.DrainFallback {
		groups = append(groups, s.dequeueFallbackContentIDs(limit))
	}
	if filter.IncludeRecent {
		remaining := limit
		if merged := mergeProjectionContentIDs(limit, groups...); len(merged) > 0 {
			remaining = limit - len(merged)
		}
		if remaining > 0 {
			recent, err := s.contentScoreRepo.ListRecentContentIDs(ctx, remaining)
			if err != nil {
				return nil, err
			}
			groups = append(groups, recent)
		}
	}
	return mergeProjectionContentIDs(limit, groups...), nil
}

func (s *FeedService) ReconcileProjectionBatch(ctx context.Context, filter ProjectionReconcileFilter) (ProjectionReconcileResult, error) {
	var result ProjectionReconcileResult
	if s.contentScoreRepo == nil {
		return result, fmt.Errorf("content score repository is required")
	}
	if s.interactionClient == nil {
		return result, errutil.ErrUnavailable
	}
	ids, err := s.selectProjectionContentIDs(ctx, filter)
	if err != nil {
		return result, err
	}
	result.Selected = len(ids)
	for _, id := range ids {
		stats, err := s.interactionClient.GetContentEngagementStats(ctx, id.String())
		if err != nil || stats == nil {
			result.Failed++
			if err != nil {
				log.Printf("Feed: projection reconcile fetch failed for %s: %v", id, err)
			}
			continue
		}
		if upsertErr := s.contentScoreRepo.UpsertEngagementCounts(
			ctx,
			id,
			stats.ViewCount,
			stats.LikeCount,
			stats.CommentCount,
			stats.ShareCount,
			stats.BookmarkCount,
		); upsertErr != nil {
			result.Failed++
			log.Printf("Feed: projection reconcile upsert failed for %s: %v", id, upsertErr)
			continue
		}
		result.Updated++
	}
	return result, nil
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
		result, err := s.ReconcileProjectionBatch(ctx, ProjectionReconcileFilter{
			Limit:         batchSize,
			IncludeRecent: true,
			DrainFallback: true,
		})
		if err != nil {
			if err != errutil.ErrUnavailable {
				log.Printf("Feed: projection reconcile failed: %v", err)
			}
			return
		}
		if result.Selected > 0 {
			log.Printf(
				"Feed: projection reconcile batch selected=%d updated=%d failed=%d",
				result.Selected,
				result.Updated,
				result.Failed,
			)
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

// GetSharePreview aggregates share-preview data for a content item using the content projection,
// content scores, and user summaries. Returns errutil.ErrNotFound when the content is not public/live.
func (s *FeedService) GetSharePreview(ctx context.Context, contentID string) (*SharePreviewOutput, error) {
	fv, err := s.GetFeedContentByContentID(ctx, contentID, nil)
	if err != nil {
		return nil, err
	}
	out := &SharePreviewOutput{
		LikeCount:    fv.LikeCount,
		CommentCount: fv.CommentCount,
		ShareCount:   fv.ShareCount,
		Gig:          fv.GigSummary,
	}
	if fv.HeroMediaSummary != nil {
		out.ThumbnailURL = fv.HeroMediaSummary.ThumbnailUrl
		out.Body = fv.HeroMediaSummary.Body
		out.BodyLocale = fv.HeroMediaSummary.BodyLocale
	}
	base := strings.TrimSuffix(s.config.ShareLinkBaseURL, "/")
	out.AppDeepLink = base + "/v/" + contentID
	if fv.Creator != nil {
		out.CreatorName = fv.Creator.Username
		out.CreatorAvatarURL = fv.Creator.AvatarURL
	}
	return out, nil
}

// Helper methods

func (s *FeedService) contentScoreToFeedContent(score *models.ContentScore, reasonType string) models.FeedContent {
	video := models.FeedContent{
		ContentID:     score.ContentID.String(),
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
		video.RankLocation = video.Location
	} else if score.PassiveGeoLatitude.Valid && score.PassiveGeoLongitude.Valid {
		video.RankLocation = &models.Location{
			Latitude:    score.PassiveGeoLatitude.Float64,
			Longitude:   score.PassiveGeoLongitude.Float64,
			City:        nullStringValue(score.PassiveGeoCity),
			Country:     nullStringValue(score.PassiveGeoCountry),
			CountryCode: nullStringValue(score.PassiveGeoCountryCode),
		}
	}
	return video
}

func (s *FeedService) filterFeedItems(videos []models.FeedContent, hiddenContents, hiddenCreators, seenContents []string) []models.FeedContent {
	hiddenContentSet := make(map[string]bool, len(hiddenContents))
	for _, id := range hiddenContents {
		hiddenContentSet[id] = true
	}

	hiddenCreatorSet := make(map[string]bool, len(hiddenCreators))
	for _, id := range hiddenCreators {
		hiddenCreatorSet[id] = true
	}

	seenSet := make(map[string]bool, len(seenContents))
	for _, id := range seenContents {
		seenSet[id] = true
	}

	result := make([]models.FeedContent, 0, len(videos))
	for _, v := range videos {
		if hiddenContentSet[v.ContentID] {
			continue
		}
		if hiddenCreatorSet[v.CreatorID.String()] {
			continue
		}
		if seenSet[v.ContentID] {
			continue
		}
		result = append(result, v)
	}
	return result
}

func normalizeDiscoverHomePageSize(pageSize int) int {
	if pageSize <= 0 {
		return discoverDefaultSectionSize
	}
	if pageSize > discoverMaxPageSize {
		return discoverMaxPageSize
	}
	return pageSize
}

func normalizeDiscoverSectionPagination(page, pageSize int) (int, int) {
	if page <= 0 {
		page = 1
	}
	if pageSize <= 0 {
		pageSize = discoverDefaultSectionSize
	}
	if pageSize > discoverMaxPageSize {
		pageSize = discoverMaxPageSize
	}
	return page, pageSize
}

func discoverHomeLimit(requestedPageSize, fallback int) int {
	if requestedPageSize <= 0 {
		return fallback
	}
	if requestedPageSize < fallback {
		return requestedPageSize
	}
	return fallback
}

func discoverCandidatePoolLimit(limit int) int {
	if limit <= 0 {
		limit = discoverDefaultSectionSize
	}
	poolLimit := limit * discoverCandidatePoolFactor
	if poolLimit < 90 {
		poolLimit = 90
	}
	if poolLimit > 300 {
		poolLimit = 300
	}
	return poolLimit
}

func isSupportedDiscoverSectionType(sectionType string) bool {
	switch sectionType {
	case models.DiscoverSectionRecommended,
		models.DiscoverSectionUrgentGigs,
		models.DiscoverSectionNearbyGigs,
		models.DiscoverSectionRemoteAndHybridGigs,
		models.DiscoverSectionVideos,
		models.DiscoverSectionPeople,
		models.DiscoverSectionTopics:
		return true
	default:
		return false
	}
}

func discoverNoticeForContext(settings models.FeedDiscoverySettings, resolvedLoc *ResolvedViewerLocation, noNearby bool) *models.DiscoverHomeNotice {
	if isCoarseIPLocation(resolvedLoc) {
		return &models.DiscoverHomeNotice{
			Type:    models.DiscoverNoticeLocationStale,
			Title:   "Precise location improves nearby results",
			Message: "Turn on precise location to see exact nearby gigs and distance badges.",
		}
	}
	if resolvedLoc != nil && !resolvedLoc.FreshForRanking {
		return &models.DiscoverHomeNotice{
			Type:    models.DiscoverNoticeLocationStale,
			Title:   "Refresh location",
			Message: "We could not verify your current location, so nearby gigs are limited.",
		}
	}
	if noNearby && resolvedLoc != nil && resolvedLoc.FreshForRanking {
		return &models.DiscoverHomeNotice{
			Type:    models.DiscoverNoticeNoNearbyGigs,
			Title:   "No nearby gigs",
			Message: "Try increasing your gig radius or check back later.",
		}
	}
	if resolvedLoc == nil && settings.ShowOnlyNearbyGigs {
		return &models.DiscoverHomeNotice{
			Type:    models.DiscoverNoticeMissingLocation,
			Title:   "Enable location",
			Message: "Turn on location to discover nearby gigs.",
		}
	}
	return nil
}

func appendScoreCandidateIDs(target *[]string, seen map[string]struct{}, scores []models.ContentScore) {
	for _, score := range scores {
		appendUniqueCandidateID(target, seen, score.ContentID.String())
	}
}

func appendUniqueCandidateID(target *[]string, seen map[string]struct{}, contentID string) {
	contentID = strings.TrimSpace(contentID)
	if contentID == "" {
		return
	}
	if _, exists := seen[contentID]; exists {
		return
	}
	seen[contentID] = struct{}{}
	*target = append(*target, contentID)
}

func compareByDistanceRecency(a, b models.FeedContent) bool {
	aDist := sortableDistanceKm(a)
	bDist := sortableDistanceKm(b)
	if aDist != bDist {
		return aDist < bDist
	}
	if !a.CreatedAt.Equal(b.CreatedAt) {
		return b.CreatedAt.Before(a.CreatedAt)
	}
	return engagementScore(a) > engagementScore(b)
}

func compareByRecencyEngagement(a, b models.FeedContent) bool {
	if !a.CreatedAt.Equal(b.CreatedAt) {
		return b.CreatedAt.Before(a.CreatedAt)
	}
	return engagementScore(a) > engagementScore(b)
}

func sortableDistanceKm(video models.FeedContent) float64 {
	if video.Location == nil || video.DistanceKm < 0 {
		return math.MaxFloat64
	}
	return video.DistanceKm
}

func engagementScore(video models.FeedContent) float64 {
	return float64(video.LikeCount) +
		float64(video.CommentCount*2) +
		float64(video.ShareCount*3) +
		float64(video.BookmarkCount*2)
}

func recencyBoost(video models.FeedContent) float64 {
	if video.CreatedAt.IsZero() {
		return 0
	}
	ageHours := time.Since(video.CreatedAt).Hours()
	return 1 / (1 + math.Max(ageHours, 0)/24)
}

func markSeenContentIDs(seen map[string]struct{}, items []models.FeedContent) {
	if seen == nil {
		return
	}
	for _, item := range items {
		if strings.TrimSpace(item.ContentID) == "" {
			continue
		}
		seen[item.ContentID] = struct{}{}
	}
}

func paginateFeedItems(items []models.FeedContent, page, pageSize int) []models.FeedContent {
	start := (page - 1) * pageSize
	if start >= len(items) {
		return []models.FeedContent{}
	}
	end := start + pageSize
	if end > len(items) {
		end = len(items)
	}
	return append([]models.FeedContent(nil), items[start:end]...)
}

func paginateCreators(items []models.CreatorSummary, page, pageSize int) []models.CreatorSummary {
	start := (page - 1) * pageSize
	if start >= len(items) {
		return []models.CreatorSummary{}
	}
	end := start + pageSize
	if end > len(items) {
		end = len(items)
	}
	return append([]models.CreatorSummary(nil), items[start:end]...)
}

func paginateHashtags(items []models.HashtagSummary, page, pageSize int) []models.HashtagSummary {
	start := (page - 1) * pageSize
	if start >= len(items) {
		return []models.HashtagSummary{}
	}
	end := start + pageSize
	if end > len(items) {
		end = len(items)
	}
	return append([]models.HashtagSummary(nil), items[start:end]...)
}

func paginateSearchQueries(items []models.SearchQuerySummary, page, pageSize int) []models.SearchQuerySummary {
	start := (page - 1) * pageSize
	if start >= len(items) {
		return []models.SearchQuerySummary{}
	}
	end := start + pageSize
	if end > len(items) {
		end = len(items)
	}
	return append([]models.SearchQuerySummary(nil), items[start:end]...)
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func (s *FeedService) applyViewerDistancesToSections(sections []models.DiscoverSection, viewerLoc *models.Location) {
	for i := range sections {
		s.applyViewerDistances(sections[i].FeedItems, viewerLoc)
	}
}

func (s *FeedService) loadFeedDiscoverySettings(ctx context.Context, userID uuid.UUID) models.FeedDiscoverySettings {
	settings := defaultFeedDiscoverySettings()
	if userID == uuid.Nil {
		return settings
	}
	if s.cache != nil {
		cached, err := s.cache.GetFeedDiscoverySettings(ctx, userID)
		if err != nil {
			log.Printf("[discovery_settings] cache_read_failed user_id=%s err=%v", userID, err)
		} else if cached != nil {
			return normalizeFeedDiscoverySettings(*cached)
		}
	}
	if s.userClient == nil {
		return settings
	}
	fetched, err := s.userClient.GetFeedDiscoverySettings(ctx, userID)
	if err != nil {
		log.Printf("[discovery_settings] lookup_failed user_id=%s err=%v", userID, err)
		return settings
	}
	if fetched == nil {
		return settings
	}
	settings = normalizeFeedDiscoverySettings(*fetched)
	if s.cache != nil {
		cachedSettings := settings
		if err := s.cache.SetFeedDiscoverySettings(ctx, userID, &cachedSettings, discoverySettingsCacheTTL); err != nil {
			log.Printf("[discovery_settings] cache_write_failed user_id=%s err=%v", userID, err)
		}
	}
	return settings
}

func normalizeFeedDiscoverySettings(settings models.FeedDiscoverySettings) models.FeedDiscoverySettings {
	settings.GigRadiusKm = normalizeGigRadiusKm(settings.GigRadiusKm)
	return settings
}

func normalizeGigRadiusKm(radiusKm int32) int32 {
	if radiusKm <= 0 {
		return defaultGigRadiusKm
	}
	closest := defaultGigRadiusKm
	closestDistance := absInt32(closest - radiusKm)
	for _, option := range allowedGigRadiusKm {
		optionDistance := absInt32(option - radiusKm)
		if optionDistance < closestDistance || (optionDistance == closestDistance && option > closest) {
			closest = option
			closestDistance = optionDistance
		}
	}
	return closest
}

func absInt32(value int32) int32 {
	if value < 0 {
		return -value
	}
	return value
}

func freshRankingLocation(resolvedLoc *ResolvedViewerLocation) *models.Location {
	if resolvedLoc == nil || !resolvedLoc.FreshForRanking {
		return nil
	}
	return resolvedLoc.Location
}

func preciseFreshRankingLocation(resolvedLoc *ResolvedViewerLocation) *models.Location {
	if isCoarseIPLocation(resolvedLoc) {
		return nil
	}
	return freshRankingLocation(resolvedLoc)
}

func isCoarseIPLocation(resolvedLoc *ResolvedViewerLocation) bool {
	return resolvedLoc != nil && resolvedLoc.Source == viewerLocationSourceIP
}

func locationPolicySettings(settings models.FeedDiscoverySettings, resolvedLoc *ResolvedViewerLocation) models.FeedDiscoverySettings {
	if isCoarseIPLocation(resolvedLoc) {
		settings.ShowOnlyNearbyGigs = false
	}
	return settings
}

func (s *FeedService) applyViewerDistances(videos []models.FeedContent, viewerLoc *models.Location) int {
	populated := 0
	for i := range videos {
		if viewerLoc == nil || !shouldExposeExactDistance(videos[i]) || videos[i].Location == nil || !isValidLocation(videos[i].Location) {
			videos[i].DistanceKm = 0
			continue
		}
		videos[i].DistanceKm = haversineDistance(
			viewerLoc.Latitude,
			viewerLoc.Longitude,
			videos[i].Location.Latitude,
			videos[i].Location.Longitude,
		)
		populated++
	}
	return populated
}

func (s *FeedService) applyGigRadiusPolicy(
	videos []models.FeedContent,
	settings models.FeedDiscoverySettings,
	viewerLoc *models.Location,
) []models.FeedContent {
	if !settings.ShowOnlyNearbyGigs {
		return videos
	}
	maxDistanceKm := float64(settings.GigRadiusKm)
	filteredCount := 0
	bypassCount := 0
	suppressedNoFreshLocation := 0
	result := make([]models.FeedContent, 0, len(videos))
	for _, video := range videos {
		gigType := normalizedGigType(video.GigSummary)
		switch gigType {
		case "":
			result = append(result, video)
		case gigTypeRemote, gigTypeHybrid:
			bypassCount++
			result = append(result, video)
		case gigTypeOnsite:
			if viewerLoc == nil {
				suppressedNoFreshLocation++
				continue
			}
			if video.Location == nil || !isValidLocation(video.Location) {
				filteredCount++
				continue
			}
			if video.DistanceKm > maxDistanceKm {
				filteredCount++
				continue
			}
			result = append(result, video)
		default:
			result = append(result, video)
		}
	}
	if filteredCount > 0 || bypassCount > 0 || suppressedNoFreshLocation > 0 {
		log.Printf(
			"[gig_radius_policy] nearby_only=%t radius_km=%d removed=%d bypassed_remote_hybrid=%d suppressed_no_fresh_location=%d",
			settings.ShowOnlyNearbyGigs,
			settings.GigRadiusKm,
			filteredCount,
			bypassCount,
			suppressedNoFreshLocation,
		)
	}
	return result
}

const (
	gigTypeOnsite = "onsite"
	gigTypeRemote = "remote"
	gigTypeHybrid = "hybrid"
)

func normalizedGigType(gig *models.GigSummary) string {
	if gig == nil {
		return ""
	}
	return strings.TrimSpace(strings.ToLower(gig.GigType))
}

func (s *FeedService) rankFeedItems(ctx context.Context, videos []models.FeedContent, userID uuid.UUID, loc *models.Location, profile *models.UserEngagementProfile) []models.FeedContent {
	// Simple scoring for now - will be replaced with ML service
	hashtagAffinities := parseAffinityMap(profile, func(p *models.UserEngagementProfile) []byte {
		return p.HashtagAffinities
	})
	creatorAffinities := parseAffinityMap(profile, func(p *models.UserEngagementProfile) []byte {
		return p.CreatorAffinities
	})

	for i := range videos {
		score := 0.0
		locationComponent := 0.0
		affinityScore := 0.0

		// Engagement score
		if videos[i].ViewCount > 0 {
			engagementRate := float64(videos[i].LikeCount+videos[i].CommentCount+videos[i].ShareCount) / float64(videos[i].ViewCount)
			score += engagementRate * s.config.EngagementWeight * 100
		}

		// Location score. Passive rank geo is internal-only and must not populate public distances.
		if itemLoc, exposeDistance := rankingLocationForFeedItem(videos[i]); loc != nil && itemLoc != nil {
			dist := videos[i].DistanceKm
			if !exposeDistance || dist == 0 {
				dist = haversineDistance(loc.Latitude, loc.Longitude, itemLoc.Latitude, itemLoc.Longitude)
			}
			if exposeDistance {
				videos[i].DistanceKm = dist
			}
			locationComponent = locationScore(dist)
			score += locationComponent * s.config.LocationWeight * 100
		}

		// Recency score
		age := time.Since(videos[i].CreatedAt).Hours()
		recencyScore := 1.0 / (1.0 + age/24.0) // Decay over days
		score += recencyScore * s.config.RecencyWeight * 100

		// Affinity score
		if len(videos[i].Hashtags) > 0 {
			affinitySum := 0.0
			for _, tag := range videos[i].Hashtags {
				if weight, ok := hashtagAffinities[tag]; ok {
					affinitySum += weight
				}
			}
			affinityScore = math.Min(affinitySum, 1.0)
			score += affinityScore * s.config.AffinityWeight * 100
		}

		if videos[i].GigSummary != nil {
			urgencyScore := gigUrgencyScore(videos[i].GigSummary.Urgency)
			if urgencyScore > 0 {
				creatorAffinityScore := 0.0
				if weight, ok := creatorAffinities[videos[i].CreatorID.String()]; ok {
					creatorAffinityScore = clamp01(weight)
				}
				preferenceScore := math.Max(affinityScore, creatorAffinityScore)
				relevanceGate := 0.6*locationComponent + 0.4*preferenceScore
				priorityBoost := 100 * 0.20 * urgencyScore * relevanceGate
				score += priorityBoost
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
		return iScore > jScore
	})

	return videos
}

func rankingLocationForFeedItem(video models.FeedContent) (*models.Location, bool) {
	if video.Location != nil && isValidLocation(video.Location) {
		return video.Location, shouldExposeExactDistance(video)
	}
	if video.RankLocation != nil && isValidLocation(video.RankLocation) {
		return video.RankLocation, false
	}
	return nil, false
}

func shouldExposeExactDistance(video models.FeedContent) bool {
	return video.GigSummary != nil || strings.EqualFold(strings.TrimSpace(video.ContentType), "gig_post")
}

func nullStringValue(value sql.NullString) string {
	if !value.Valid {
		return ""
	}
	return strings.TrimSpace(value.String)
}

func (s *FeedService) rankFollowingItems(videos []models.FeedContent) []models.FeedContent {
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

func gigUrgencyString(value gigv1.GigUrgency) string {
	switch value {
	case gigv1.GigUrgency_GIG_URGENCY_REGULAR:
		return "regular"
	case gigv1.GigUrgency_GIG_URGENCY_HIGH_PRIORITY:
		return "high_priority"
	case gigv1.GigUrgency_GIG_URGENCY_URGENT:
		return "urgent"
	default:
		return ""
	}
}

func gigTypeString(value gigv1.GigType) string {
	switch value {
	case gigv1.GigType_GIG_TYPE_ONSITE:
		return gigTypeOnsite
	case gigv1.GigType_GIG_TYPE_REMOTE:
		return gigTypeRemote
	case gigv1.GigType_GIG_TYPE_HYBRID:
		return gigTypeHybrid
	default:
		return ""
	}
}

func gigUrgencyScore(value string) float64 {
	switch strings.TrimSpace(value) {
	case "high_priority":
		return 0.65
	case "urgent":
		return 1.0
	default:
		return 0.0
	}
}

func parseAffinityMap(profile *models.UserEngagementProfile, selector func(*models.UserEngagementProfile) []byte) map[string]float64 {
	if profile == nil {
		return map[string]float64{}
	}
	raw := selector(profile)
	if len(raw) == 0 {
		return map[string]float64{}
	}
	out := make(map[string]float64)
	if err := json.Unmarshal(raw, &out); err != nil {
		return map[string]float64{}
	}
	return out
}

func clamp01(value float64) float64 {
	return math.Max(0.0, math.Min(1.0, value))
}

func (s *FeedService) ResolveEffectiveViewerLocation(ctx context.Context, userID uuid.UUID, requestLoc *models.Location) (*ResolvedViewerLocation, error) {
	return s.resolveEffectiveViewerLocation(ctx, userID, requestLoc, nil)
}

func (s *FeedService) ResolveEffectiveViewerLocationWithGatewayGeo(ctx context.Context, userID uuid.UUID, requestLoc *models.Location, gatewayGeoLoc *models.Location) (*ResolvedViewerLocation, error) {
	return s.resolveEffectiveViewerLocation(ctx, userID, requestLoc, gatewayGeoLoc)
}

func (s *FeedService) resolveEffectiveViewerLocation(ctx context.Context, userID uuid.UUID, requestLoc *models.Location, gatewayGeoLoc *models.Location) (*ResolvedViewerLocation, error) {
	requestLoc = sanitizeLocation(requestLoc)
	if isValidLocation(requestLoc) {
		log.Printf("[location] effective_location_source_request user_id=%s", userID)
		return &ResolvedViewerLocation{
			Location:        requestLoc,
			Source:          viewerLocationSourceRequest,
			AcceptedAt:      s.timeNow(),
			FreshForRanking: true,
		}, nil
	}
	if requestLoc != nil {
		log.Printf("[location] effective_location_request_invalid user_id=%s", userID)
	}

	stored, err := s.loadAcceptedUserLocation(ctx, userID)
	if err != nil {
		if coarseLoc := s.gatewayGeoLocation(gatewayGeoLoc); coarseLoc != nil {
			log.Printf("[location] effective_location_source_gateway_geo user_id=%s stored_lookup_failed=true", userID)
			return &ResolvedViewerLocation{
				Location:        coarseLoc,
				Source:          viewerLocationSourceIP,
				AcceptedAt:      coarseLoc.UpdatedAt,
				FreshForRanking: true,
			}, nil
		}
		return nil, err
	}

	now := s.timeNow()
	if stored != nil {
		age := now.Sub(stored.UpdatedAt)
		if age <= viewerLocationFreshTTL {
			log.Printf("[location] effective_location_source_stored user_id=%s", userID)
			return &ResolvedViewerLocation{
				Location:        stored,
				Source:          viewerLocationSourceStored,
				AcceptedAt:      stored.UpdatedAt,
				FreshForRanking: true,
			}, nil
		}
	}

	if coarseLoc := s.gatewayGeoLocation(gatewayGeoLoc); coarseLoc != nil {
		log.Printf("[location] effective_location_source_gateway_geo user_id=%s", userID)
		return &ResolvedViewerLocation{
			Location:        coarseLoc,
			Source:          viewerLocationSourceIP,
			AcceptedAt:      coarseLoc.UpdatedAt,
			FreshForRanking: true,
		}, nil
	}

	if stored == nil {
		return nil, nil
	}

	age := now.Sub(stored.UpdatedAt)
	if age > viewerLocationExpiryTTL {
		log.Printf("[location] effective_location_stale user_id=%s age=%s expired=true", userID, age)
		return nil, nil
	}

	log.Printf("[location] effective_location_stale user_id=%s age=%s expired=false", userID, age)
	return &ResolvedViewerLocation{
		Location:        stored,
		Source:          viewerLocationSourceStored,
		AcceptedAt:      stored.UpdatedAt,
		FreshForRanking: false,
	}, nil
}

func (s *FeedService) gatewayGeoLocation(loc *models.Location) *models.Location {
	loc = sanitizeLocation(loc)
	if !isValidLocation(loc) {
		return nil
	}
	loc.UpdatedAt = s.timeNow()
	return loc
}

func (s *FeedService) loadAcceptedUserLocation(ctx context.Context, userID uuid.UUID) (*models.Location, error) {
	if s.cache != nil {
		cached, err := s.cache.GetUserLocation(ctx, userID)
		if err != nil {
			log.Printf("[location] user_location_cache_read_failed user_id=%s err=%v", userID, err)
		} else if cached != nil {
			cached = sanitizeLocation(cached)
			if isValidLocation(cached) && !cached.UpdatedAt.IsZero() {
				return cached, nil
			}
		}
	}

	if s.locationRepo == nil {
		return nil, nil
	}

	stored, err := s.locationRepo.GetUserLocation(ctx, userID)
	if err != nil {
		return nil, err
	}
	if stored == nil {
		return nil, nil
	}

	loc := sanitizeLocation(locationFromUserLocation(stored))
	if !isValidLocation(loc) {
		return nil, nil
	}

	remainingTTL := viewerLocationCacheTTL - s.timeNow().Sub(loc.UpdatedAt)
	if remainingTTL > 0 && s.cache != nil {
		if err := s.cache.SetUserLocation(ctx, userID, loc, remainingTTL); err != nil {
			log.Printf("[location] user_location_cache_write_failed user_id=%s err=%v", userID, err)
		}
	}

	return loc, nil
}

func (s *FeedService) invalidateLocationSensitiveFeeds(ctx context.Context, userID uuid.UUID) {
	if s.cache == nil {
		return
	}
	observability.IncLocationInvalidation()
	for _, feedType := range []string{models.FeedTypeFYP, models.FeedTypeFollowing, models.FeedTypeNearby} {
		if err := s.cache.InvalidateFeed(ctx, userID, feedType, ""); err != nil {
			log.Printf("[location] feed_invalidation_failed user_id=%s feed_type=%s err=%v", userID, feedType, err)
		}
	}
	if err := s.cache.DeleteDiscoverHome(ctx, userID); err != nil {
		log.Printf("[location] discover_home_invalidation_failed user_id=%s err=%v", userID, err)
	}
	if err := s.cache.DeleteDiscoverSection(ctx, userID); err != nil {
		log.Printf("[location] discover_section_invalidation_failed user_id=%s err=%v", userID, err)
	}
}

func (s *FeedService) invalidateDiscoverySettingsSensitiveFeeds(ctx context.Context, userID uuid.UUID) {
	if s.cache == nil {
		return
	}
	observability.IncDiscoverySettingsInvalidation()
	if err := s.cache.DeleteFeedDiscoverySettings(ctx, userID); err != nil {
		log.Printf("[discovery_settings] cache_delete_failed user_id=%s err=%v", userID, err)
	}
	for _, feedType := range []string{models.FeedTypeFYP, models.FeedTypeFollowing} {
		if err := s.cache.InvalidateFeed(ctx, userID, feedType, ""); err != nil {
			log.Printf("[discovery_settings] feed_invalidation_failed user_id=%s feed_type=%s err=%v", userID, feedType, err)
		}
	}
	if err := s.cache.DeleteDiscoverHome(ctx, userID); err != nil {
		log.Printf("[discovery_settings] discover_home_invalidation_failed user_id=%s err=%v", userID, err)
	}
	if err := s.cache.DeleteDiscoverSection(ctx, userID); err != nil {
		log.Printf("[discovery_settings] discover_section_invalidation_failed user_id=%s err=%v", userID, err)
	}
}

func (s *FeedService) timeNow() time.Time {
	if s != nil && s.now != nil {
		return s.now()
	}
	return time.Now()
}

func isValidLocation(loc *models.Location) bool {
	if loc == nil {
		return false
	}
	return isValidLatitude(loc.Latitude) && isValidLongitude(loc.Longitude)
}

func isValidLatitude(value float64) bool {
	return isFiniteCoordinate(value) && value >= -90 && value <= 90
}

func isValidLongitude(value float64) bool {
	return isFiniteCoordinate(value) && value >= -180 && value <= 180
}

func isFiniteCoordinate(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0)
}

func sanitizeLocation(loc *models.Location) *models.Location {
	if loc == nil {
		return nil
	}
	sanitized := cloneLocation(loc)
	sanitized.City = strings.TrimSpace(sanitized.City)
	sanitized.Country = strings.TrimSpace(sanitized.Country)
	sanitized.CountryCode = strings.TrimSpace(sanitized.CountryCode)
	sanitized.PlaceName = strings.TrimSpace(sanitized.PlaceName)
	return sanitized
}

func cloneLocation(loc *models.Location) *models.Location {
	if loc == nil {
		return nil
	}
	cloned := *loc
	return &cloned
}

func locationFromUserLocation(loc *models.UserLocation) *models.Location {
	if loc == nil {
		return nil
	}
	out := &models.Location{
		Latitude:  loc.Latitude,
		Longitude: loc.Longitude,
		UpdatedAt: loc.UpdatedAt,
	}
	if loc.City.Valid {
		out.City = loc.City.String
	}
	if loc.Country.Valid {
		out.Country = loc.Country.String
	}
	if loc.CountryCode.Valid {
		out.CountryCode = loc.CountryCode.String
	}
	if loc.PlaceName.Valid {
		out.PlaceName = loc.PlaceName.String
	}
	return out
}

func shouldAcceptLocationUpdate(now time.Time, current, next *models.Location) (bool, string) {
	if !isValidLocation(next) {
		return false, "invalid"
	}
	if !isValidLocation(current) || current.UpdatedAt.IsZero() {
		return true, "first_accept"
	}

	age := now.Sub(current.UpdatedAt)
	if locationMetadataChanged(current, next) {
		return true, "metadata_changed"
	}
	if age > viewerLocationFreshTTL {
		return true, "stale_refresh"
	}

	displacementKm := haversineDistance(current.Latitude, current.Longitude, next.Latitude, next.Longitude)
	if displacementKm >= viewerLocationForceRefreshKm {
		return true, "force_refresh"
	}
	if displacementKm >= viewerLocationMinDisplacementKm && age >= viewerLocationUpdateCooldown {
		return true, "material_move"
	}
	if displacementKm < viewerLocationMinDisplacementKm {
		return false, "ignored_small_move"
	}
	return false, "cooldown"
}

func locationMetadataChanged(current, next *models.Location) bool {
	if current == nil || next == nil {
		return false
	}
	return normalizeLocationText(current.City) != normalizeLocationText(next.City) ||
		normalizeLocationText(current.Country) != normalizeLocationText(next.Country) ||
		normalizeLocationText(current.CountryCode) != normalizeLocationText(next.CountryCode) ||
		normalizeLocationText(current.PlaceName) != normalizeLocationText(next.PlaceName)
}

func normalizeLocationText(value string) string {
	return strings.ToLower(strings.TrimSpace(value))
}

func observeSurfaceLocationState(surface string, resolvedLoc *ResolvedViewerLocation) {
	state := "missing"
	if resolvedLoc != nil {
		if isCoarseIPLocation(resolvedLoc) && resolvedLoc.FreshForRanking {
			state = "ip_coarse"
		} else if resolvedLoc.FreshForRanking {
			state = "gps_fresh"
		} else {
			state = "gps_stale"
		}
	}
	observability.RecordLocationState(surface, state)
}

func rankerMetricLabel(variant string) string {
	if strings.Contains(variant, "ranker:fallback") {
		return "fallback"
	}
	if strings.Contains(variant, "ranker:ml:") {
		return "ml"
	}
	return "deterministic"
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
