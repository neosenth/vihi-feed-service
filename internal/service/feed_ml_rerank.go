package service

import (
	"context"
	"fmt"
	"hash/fnv"
	"log"
	"sort"
	"strings"
	"time"

	"connectrpc.com/connect"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/mlclient"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/models"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/observability"
	feedv1 "git.xsenth.com/neosenth/vihi-gen-go/feed/v1"
	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	"github.com/google/uuid"
)

const (
	fypCandidatePoolTarget             = 300
	followingCandidatePoolTarget       = 200
	discoverSectionCandidatePoolTarget = 150
	searchCandidatePoolMin             = 100
	searchCandidatePoolMax             = 300
	searchCandidatePoolFactor          = 5
	fypFollowingCreatorPoolLimit       = 100
)

type mlRerankOutcome struct {
	Items                []models.FeedContent
	Ranker               string
	ModelVersion         string
	UsedFallbackFeatures bool
	Err                  error
}

func rankerVariant(baseVariant, ranker string) string {
	if strings.TrimSpace(ranker) == "" {
		return baseVariant
	}
	if strings.TrimSpace(baseVariant) == "" {
		return fmt.Sprintf("ranker:%s", ranker)
	}
	return fmt.Sprintf("ranker:%s:%s", ranker, baseVariant)
}

func (s *FeedService) deterministicRankerVariant() string {
	return "deterministic"
}

func (s *FeedService) fallbackRankerVariant() string {
	return "fallback"
}

func (s *FeedService) configuredMLRankerVariant() string {
	version := "unknown"
	if s != nil && s.mlConfig != nil {
		version = strings.TrimSpace(s.mlConfig.ModelVersion)
		if version == "" {
			version = "unknown"
		}
	}
	return fmt.Sprintf("ml:%s", sanitizeRankerComponent(version))
}

func (s *FeedService) fallbackMLCacheTTL(defaultTTL time.Duration) time.Duration {
	if s != nil && s.mlConfig != nil && s.mlConfig.FallbackCacheTTL > 0 {
		return s.mlConfig.FallbackCacheTTL
	}
	return defaultTTL
}

func sanitizeRankerComponent(value string) string {
	replacer := strings.NewReplacer(":", "_", " ", "_", "/", "_")
	value = replacer.Replace(strings.TrimSpace(value))
	if value == "" {
		return "unknown"
	}
	return value
}

func (s *FeedService) isMLEnabledForSurface(surface feedv1.RankingSurface) bool {
	if s == nil || s.mlClient == nil || s.mlConfig == nil || !s.mlConfig.Enabled {
		return false
	}
	switch surface {
	case feedv1.RankingSurface_RANKING_SURFACE_FOR_YOU_MIXED:
		return s.mlConfig.EnableFYPRerank
	case feedv1.RankingSurface_RANKING_SURFACE_FOLLOWING:
		return s.mlConfig.EnableFollowingRerank
	case feedv1.RankingSurface_RANKING_SURFACE_DISCOVER_HOME_GIGS,
		feedv1.RankingSurface_RANKING_SURFACE_DISCOVER_HOME_VIDEOS:
		return s.mlConfig.EnableDiscoverRerank
	case feedv1.RankingSurface_RANKING_SURFACE_SEARCH_CONTENT:
		return s.mlConfig.EnableSearchRerank
	default:
		return false
	}
}

func (s *FeedService) mlRolloutPercentForSurface(surface feedv1.RankingSurface) int {
	if s == nil || s.mlConfig == nil {
		return 0
	}
	switch surface {
	case feedv1.RankingSurface_RANKING_SURFACE_FOR_YOU_MIXED:
		return s.mlConfig.RolloutPercentFYP
	case feedv1.RankingSurface_RANKING_SURFACE_FOLLOWING:
		return s.mlConfig.RolloutPercentFollowing
	case feedv1.RankingSurface_RANKING_SURFACE_DISCOVER_HOME_GIGS,
		feedv1.RankingSurface_RANKING_SURFACE_DISCOVER_HOME_VIDEOS:
		return s.mlConfig.RolloutPercentDiscover
	case feedv1.RankingSurface_RANKING_SURFACE_SEARCH_CONTENT:
		return s.mlConfig.RolloutPercentSearch
	default:
		return 0
	}
}

func (s *FeedService) isMLCohortEligible(surface feedv1.RankingSurface, userID uuid.UUID) bool {
	percent := s.mlRolloutPercentForSurface(surface)
	if percent <= 0 {
		return false
	}
	if percent >= 100 {
		return true
	}
	if s == nil || s.mlConfig == nil || strings.TrimSpace(s.mlConfig.CohortSalt) == "" || userID == uuid.Nil {
		return false
	}
	hash := fnv.New32a()
	_, _ = hash.Write([]byte(userID.String()))
	_, _ = hash.Write([]byte(":"))
	_, _ = hash.Write([]byte(surface.String()))
	_, _ = hash.Write([]byte(":"))
	_, _ = hash.Write([]byte(strings.TrimSpace(s.mlConfig.CohortSalt)))
	return int(hash.Sum32()%100) < percent
}

func (s *FeedService) isMLEnabledForUser(surface feedv1.RankingSurface, userID uuid.UUID) bool {
	if !s.isMLEnabledForSurface(surface) {
		return false
	}
	return s.isMLCohortEligible(surface, userID)
}

func (s *FeedService) shouldSampleMLBreakdown(requestID string) bool {
	if s == nil || s.mlConfig == nil {
		return false
	}
	rate := s.mlConfig.DebugScoreBreakdownSampling
	if rate <= 0 {
		return false
	}
	if rate >= 1 {
		return true
	}
	hash := fnv.New32a()
	_, _ = hash.Write([]byte(requestID))
	return float64(hash.Sum32()%10000)/10000.0 < rate
}

func viewerLocationProto(loc *models.Location) *feedv1.Location {
	if loc == nil || !isValidLocation(loc) {
		return nil
	}
	return &feedv1.Location{
		Latitude:    loc.Latitude,
		Longitude:   loc.Longitude,
		City:        loc.City,
		Country:     loc.Country,
		CountryCode: loc.CountryCode,
		PlaceName:   loc.PlaceName,
	}
}

func discoveryPolicyProto(settings models.FeedDiscoverySettings) *feedv1.DiscoveryPolicyContext {
	return &feedv1.DiscoveryPolicyContext{
		ShowOnlyNearbyGigs: settings.ShowOnlyNearbyGigs,
		GigRadiusKm:        settings.GigRadiusKm,
	}
}

func (s *FeedService) rerankCandidatesWithML(
	ctx context.Context,
	userID uuid.UUID,
	surface feedv1.RankingSurface,
	feedType feedv1.FeedType,
	candidates []models.FeedContent,
	settings models.FeedDiscoverySettings,
	viewerLoc *models.Location,
	candidatePoolLimit int,
	applyDiversity func([]models.FeedContent) []models.FeedContent,
) mlRerankOutcome {
	deduped := dedupeFeedContentsByContentID(candidates)
	if !s.isMLEnabledForUser(surface, userID) || len(deduped) == 0 {
		if applyDiversity != nil {
			deduped = applyDiversity(deduped)
		}
		return mlRerankOutcome{
			Items:        deduped,
			Ranker:       s.deterministicRankerVariant(),
			Err:          nil,
			ModelVersion: "",
		}
	}

	head := deduped
	tail := []models.FeedContent(nil)
	if candidatePoolLimit > 0 && len(deduped) > candidatePoolLimit {
		head = append([]models.FeedContent(nil), deduped[:candidatePoolLimit]...)
		tail = append([]models.FeedContent(nil), deduped[candidatePoolLimit:]...)
	}

	requestID := uuid.NewString()
	includeBreakdown := s.shouldSampleMLBreakdown(requestID)
	candidateIDs := make([]string, 0, len(head))
	for _, item := range head {
		contentID := strings.TrimSpace(item.ContentID)
		if contentID == "" {
			continue
		}
		candidateIDs = append(candidateIDs, contentID)
	}
	if len(candidateIDs) == 0 {
		if applyDiversity != nil {
			deduped = applyDiversity(deduped)
		}
		return mlRerankOutcome{Items: deduped, Ranker: s.deterministicRankerVariant()}
	}

	startedAt := time.Now()
	resp, err := s.mlClient.GetRecommendations(ctx, mlclient.RecommendationRequest{
		UserID:                userID.String(),
		Limit:                 int32(len(candidateIDs)),
		FeedType:              feedType,
		ViewerLocation:        viewerLocationProto(viewerLoc),
		Surface:               surface,
		DiscoveryPolicy:       discoveryPolicyProto(settings),
		CandidateContentIDs:   candidateIDs,
		IncludeScoreBreakdown: includeBreakdown,
		RequestID:             requestID,
	})
	duration := time.Since(startedAt)
	if err != nil {
		outcome := mlRequestOutcome(err)
		observability.RecordMLRequest(surface.String(), outcome, duration, len(candidateIDs), 0)
		observability.IncMLFallback(surface.String(), outcome)
		locationState := "missing"
		if viewerLoc != nil {
			locationState = "fresh"
		}
		log.Printf(
			"[feed_ml] rerank_failed surface=%s candidate_count=%d request_id=%s location_state=%s outcome=%s error_code=%s",
			surface.String(),
			len(candidateIDs),
			requestID,
			locationState,
			outcome,
			connect.CodeOf(err).String(),
		)
		if applyDiversity != nil {
			deduped = applyDiversity(deduped)
		}
		return mlRerankOutcome{
			Items:        deduped,
			Ranker:       s.fallbackRankerVariant(),
			Err:          err,
			ModelVersion: "",
		}
	}
	observability.RecordMLRequest(surface.String(), "success", duration, len(candidateIDs), len(resp.Contents))

	rerankedHead := applyMLScores(head, resp.Contents)
	combined := append(rerankedHead, tail...)
	combined = dedupeFeedContentsByContentID(combined)
	if applyDiversity != nil {
		combined = applyDiversity(combined)
	}
	s.logMLScoreBreakdownSample(requestID, surface, len(candidateIDs), resp)
	modelVersion := strings.TrimSpace(resp.ModelVersion)
	if modelVersion == "" {
		modelVersion = sanitizeRankerComponent(s.currentMLModelVersion())
	}
	return mlRerankOutcome{
		Items:                combined,
		Ranker:               fmt.Sprintf("ml:%s", sanitizeRankerComponent(modelVersion)),
		ModelVersion:         modelVersion,
		UsedFallbackFeatures: resp.UsedFallbackFeatures,
	}
}

func (s *FeedService) currentMLModelVersion() string {
	if s == nil || s.mlConfig == nil {
		return "unknown"
	}
	if strings.TrimSpace(s.mlConfig.ModelVersion) == "" {
		return "unknown"
	}
	return s.mlConfig.ModelVersion
}

func applyMLScores(candidates []models.FeedContent, scores []*feedv1.ScoredContent) []models.FeedContent {
	if len(candidates) == 0 {
		return []models.FeedContent{}
	}
	if len(scores) == 0 {
		return append([]models.FeedContent(nil), candidates...)
	}

	byID := make(map[string]models.FeedContent, len(candidates))
	originalOrder := make([]string, 0, len(candidates))
	for _, item := range candidates {
		contentID := strings.TrimSpace(item.ContentID)
		if contentID == "" {
			continue
		}
		if _, exists := byID[contentID]; exists {
			continue
		}
		byID[contentID] = item
		originalOrder = append(originalOrder, contentID)
	}

	result := make([]models.FeedContent, 0, len(byID))
	seen := make(map[string]struct{}, len(byID))
	for _, scored := range scores {
		contentID := strings.TrimSpace(scored.GetContentId())
		item, exists := byID[contentID]
		if !exists {
			continue
		}
		item = applyMLScoreBreakdown(item, scored)
		result = append(result, item)
		seen[contentID] = struct{}{}
	}

	for _, contentID := range originalOrder {
		if _, exists := seen[contentID]; exists {
			continue
		}
		result = append(result, byID[contentID])
	}

	return result
}

func applyMLScoreBreakdown(item models.FeedContent, scored *feedv1.ScoredContent) models.FeedContent {
	if item.FeedReason == nil {
		item.FeedReason = &models.FeedReason{
			Type:   models.FeedReasonRelevant,
			Scores: make(map[string]float64),
		}
	}
	if item.FeedReason.Scores == nil {
		item.FeedReason.Scores = make(map[string]float64)
	}
	item.FeedReason.Type = models.FeedReasonRelevant
	item.FeedReason.Scores["total"] = scored.GetScore()
	for key, value := range scored.GetScoreBreakdown() {
		item.FeedReason.Scores[key] = value
	}
	return item
}

func dedupeFeedContentsByContentID(items []models.FeedContent) []models.FeedContent {
	if len(items) == 0 {
		return []models.FeedContent{}
	}
	deduped := make([]models.FeedContent, 0, len(items))
	seen := make(map[string]struct{}, len(items))
	for _, item := range items {
		contentID := strings.TrimSpace(item.ContentID)
		if contentID == "" {
			continue
		}
		if _, exists := seen[contentID]; exists {
			continue
		}
		seen[contentID] = struct{}{}
		deduped = append(deduped, item)
	}
	return deduped
}

func applyContentIDDedupOnly(items []models.FeedContent) []models.FeedContent {
	return dedupeFeedContentsByContentID(items)
}

func applyForYouDiversity(items []models.FeedContent) []models.FeedContent {
	items = dedupeFeedContentsByContentID(items)
	if len(items) <= 1 {
		return items
	}

	remaining := append([]models.FeedContent(nil), items...)
	selected := make([]models.FeedContent, 0, len(items))
	for len(remaining) > 0 {
		picked := false
		for idx, candidate := range remaining {
			if violatesForYouDiversity(selected, candidate) {
				continue
			}
			selected = append(selected, candidate)
			remaining = append(remaining[:idx], remaining[idx+1:]...)
			picked = true
			break
		}
		if !picked {
			selected = append(selected, remaining[0])
			remaining = remaining[1:]
		}
	}
	return selected
}

func violatesForYouDiversity(selected []models.FeedContent, candidate models.FeedContent) bool {
	if candidate.CreatorID != uuid.Nil {
		count := 0
		start := 0
		if len(selected) > 9 {
			start = len(selected) - 9
		}
		for _, item := range selected[start:] {
			if item.CreatorID == candidate.CreatorID {
				count++
			}
		}
		if count >= 2 {
			return true
		}
	}

	if candidate.GigSummary != nil && len(selected) >= 3 {
		if selected[len(selected)-1].GigSummary != nil &&
			selected[len(selected)-2].GigSummary != nil &&
			selected[len(selected)-3].GigSummary != nil {
			return true
		}
	}
	return false
}

func (s *FeedService) logMLScoreBreakdownSample(
	requestID string,
	surface feedv1.RankingSurface,
	candidateCount int,
	resp *mlclient.RecommendationResponse,
) {
	if resp == nil || !s.shouldSampleMLBreakdown(requestID) {
		return
	}
	type summary struct {
		Score float64
	}
	highlights := make([]summary, 0, minInt(len(resp.Contents), 5))
	for _, scored := range resp.Contents {
		highlights = append(highlights, summary{Score: scored.GetScore()})
		if len(highlights) >= 5 {
			break
		}
	}
	log.Printf(
		"[feed_ml] rerank_sample request_id=%s surface=%s candidate_count=%d returned_count=%d model_version=%s used_fallback_features=%t top_scores=%v",
		requestID,
		surface.String(),
		candidateCount,
		len(resp.Contents),
		resp.ModelVersion,
		resp.UsedFallbackFeatures,
		highlights,
	)
}

func mlRequestOutcome(err error) string {
	switch connect.CodeOf(err) {
	case connect.CodeDeadlineExceeded:
		return "timeout"
	case connect.CodeResourceExhausted:
		return "resource_exhausted"
	default:
		return "error"
	}
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func searchCandidatePoolLimit(limit int) int {
	if limit <= 0 {
		limit = 20
	}
	pool := limit * searchCandidatePoolFactor
	if pool < searchCandidatePoolMin {
		return searchCandidatePoolMin
	}
	if pool > searchCandidatePoolMax {
		return searchCandidatePoolMax
	}
	return pool
}

func discoverSectionSurface(sectionType string) (feedv1.RankingSurface, bool) {
	switch sectionType {
	case models.DiscoverSectionUrgentGigs, models.DiscoverSectionNearbyGigs, models.DiscoverSectionRemoteAndHybridGigs:
		return feedv1.RankingSurface_RANKING_SURFACE_DISCOVER_HOME_GIGS, true
	case models.DiscoverSectionVideos:
		return feedv1.RankingSurface_RANKING_SURFACE_DISCOVER_HOME_VIDEOS, true
	default:
		return feedv1.RankingSurface_RANKING_SURFACE_UNSPECIFIED, false
	}
}

func (s *FeedService) rerankDiscoverSectionItems(
	ctx context.Context,
	userID uuid.UUID,
	sectionType string,
	items []models.FeedContent,
	settings models.FeedDiscoverySettings,
	rankingLoc *models.Location,
) mlRerankOutcome {
	surface, ok := discoverSectionSurface(sectionType)
	if !ok {
		return mlRerankOutcome{
			Items:  dedupeFeedContentsByContentID(items),
			Ranker: s.deterministicRankerVariant(),
		}
	}
	return s.rerankCandidatesWithML(
		ctx,
		userID,
		surface,
		feedv1.FeedType_FEED_TYPE_UNSPECIFIED,
		items,
		settings,
		rankingLoc,
		discoverSectionCandidatePoolTarget,
		applyContentIDDedupOnly,
	)
}

func mergeRankerVariants(current, next string) string {
	if strings.HasPrefix(current, "fallback") || strings.HasPrefix(next, "fallback") {
		return "fallback"
	}
	if strings.HasPrefix(next, "ml:") {
		return next
	}
	if strings.HasPrefix(current, "ml:") {
		return current
	}
	if current != "" {
		return current
	}
	if next != "" {
		return next
	}
	return "deterministic"
}

func (s *FeedService) loadForYouCandidates(
	ctx context.Context,
	userID uuid.UUID,
	rankingLoc *models.Location,
	settings models.FeedDiscoverySettings,
	candidateLimit int,
) ([]models.FeedContent, error) {
	candidateIDs := make([]string, 0, candidateLimit)
	seen := make(map[string]struct{}, candidateLimit)
	seedRadiusKm := s.candidateSeedRadiusKm(settings)

	if rankingLoc != nil && s.gigClient != nil {
		priorityGigs, err := s.gigClient.ListPriorityGigCandidates(
			ctx,
			rankingLoc.Latitude,
			rankingLoc.Longitude,
			seedRadiusKm,
			priorityCandidateSeedLimit(candidateLimit),
		)
		if err != nil {
			log.Printf("FYP: failed to load priority gig candidates: %v", err)
		} else {
			appendGigCandidateIDs(&candidateIDs, seen, priorityGigs)
		}
	}

	if rankingLoc != nil && s.contentScoreRepo != nil {
		scores, err := s.contentScoreRepo.GetNearbyContents(
			ctx,
			rankingLoc.Latitude,
			rankingLoc.Longitude,
			seedRadiusKm,
			candidateLimit,
		)
		if err != nil {
			log.Printf("FYP: failed to load nearby candidates: %v", err)
		} else {
			appendScoreCandidateIDs(&candidateIDs, seen, scores)
		}
	}

	if s.contentScoreRepo != nil {
		top, err := s.contentScoreRepo.GetTopContentsByQuality(ctx, candidateLimit)
		if err != nil {
			log.Printf("FYP: failed to load quality candidates: %v", err)
		} else {
			appendScoreCandidateIDs(&candidateIDs, seen, top)
		}
	}

	if s.feedRepo != nil {
		trending, err := s.feedRepo.GetTrendingContents(ctx, models.TrendingPeriodDaily, "", candidateLimit, 0)
		if err != nil {
			log.Printf("FYP: failed to load trending candidates: %v", err)
		} else {
			for _, item := range trending {
				appendUniqueCandidateID(&candidateIDs, seen, item.ContentID.String())
			}
		}
	}

	if s.userClient != nil && s.contentScoreRepo != nil {
		followResolver, ok := s.userClient.(interface {
			GetFollowing(context.Context, uuid.UUID, int, int) ([]uuid.UUID, int64, error)
		})
		if !ok {
			requester := &userID
			return s.batchGetFeedContentsByContentIDs(ctx, candidateIDs, requester)
		}
		followingIDs, _, err := followResolver.GetFollowing(ctx, userID, fypFollowingCreatorPoolLimit, 0)
		if err != nil {
			log.Printf("FYP: failed to load followed creators: %v", err)
		} else if len(followingIDs) > 0 {
			followingScores, scoreErr := s.contentScoreRepo.GetContentsByCreators(ctx, followingIDs, candidateLimit)
			if scoreErr != nil {
				log.Printf("FYP: failed to load followed creator candidates: %v", scoreErr)
			} else {
				appendScoreCandidateIDs(&candidateIDs, seen, followingScores)
			}
		}
	}

	if len(candidateIDs) > candidateLimit {
		candidateIDs = candidateIDs[:candidateLimit]
	}
	requester := &userID
	return s.batchGetFeedContentsByContentIDs(ctx, candidateIDs, requester)
}

func appendGigCandidateIDs(target *[]string, seen map[string]struct{}, gigs []*gigv1.Gig) {
	for _, gig := range gigs {
		if gig == nil {
			continue
		}
		appendUniqueCandidateID(target, seen, strings.TrimSpace(gig.GetContentId()))
	}
}

func priorityCandidateSeedLimit(candidateLimit int) int32 {
	if candidateLimit <= 0 || candidateLimit > 50 {
		return 50
	}
	return int32(candidateLimit)
}

func (s *FeedService) candidateSeedRadiusKm(
	settings models.FeedDiscoverySettings,
) float64 {
	radiusKm := s.config.DefaultNearbyRadiusKm
	if settings.GigRadiusKm > 0 {
		radiusKm = float64(settings.GigRadiusKm)
	}
	if s.config.MaxNearbyRadiusKm > 0 && radiusKm > s.config.MaxNearbyRadiusKm {
		radiusKm = s.config.MaxNearbyRadiusKm
	}
	if radiusKm <= 0 {
		return float64(defaultGigRadiusKm)
	}
	return radiusKm
}

func sortByMLTotal(items []models.FeedContent) {
	sort.SliceStable(items, func(i, j int) bool {
		return feedReasonScore(items[j], "total") > feedReasonScore(items[i], "total")
	})
}

func feedReasonScore(item models.FeedContent, key string) float64 {
	if item.FeedReason == nil || item.FeedReason.Scores == nil {
		return 0
	}
	return item.FeedReason.Scores[key]
}
