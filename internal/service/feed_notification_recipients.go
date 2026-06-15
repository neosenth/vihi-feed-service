package service

import (
	"context"
	"log"
	"sort"
	"strings"

	"git.xsenth.com/neosenth/vihi-feed-service/internal/mlclient"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/models"
	"git.xsenth.com/neosenth/vihi-feed-service/pkg/errutil"
	feedv1 "git.xsenth.com/neosenth/vihi-gen-go/feed/v1"
	"github.com/google/uuid"
)

const (
	notificationRecipientsBatchSize      = 200
	notificationFollowingCandidatePool   = 500
	notificationInterestCandidatePool    = 250
	notificationGigNearbyCandidatePool   = 1000
	defaultNotificationFollowingLimit    = 300
	defaultNotificationInterestLimit     = 100
	defaultNotificationRecipientTotalCap = 350
	// Gigs fan out aggressively to nearby users, so they get a larger total cap.
	gigNotificationRecipientTotalCap = 1000
)

type NotificationRecipientSelection struct {
	Recipients           []*feedv1.NotificationRecipient
	ModelVersion         string
	UsedFallbackFeatures bool
}

func normalizeRecipientLimit(value, fallback, hardCap int) int {
	if value <= 0 {
		value = fallback
	}
	if hardCap > 0 && value > hardCap {
		value = hardCap
	}
	return value
}

func (s *FeedService) GetNotificationRecipientsForContent(
	ctx context.Context,
	contentID string,
	followingLimit int,
	interestLimit int,
	totalLimit int,
) (*NotificationRecipientSelection, error) {
	contentID = strings.TrimSpace(contentID)
	if contentID == "" {
		return nil, errutil.ErrInvalidInput
	}
	if s.mlClient == nil {
		return nil, errutil.ErrUnavailable
	}

	item, err := s.GetFeedContentByContentID(ctx, contentID, nil)
	if err != nil {
		return nil, err
	}
	if item == nil || item.CreatorID == uuid.Nil {
		return nil, errutil.ErrNotFound
	}

	// Close the publish->ingest race: make sure feed-ml has the item as a
	// rankable feature row before ranking. EnsureItemIngested self-hydrates it.
	if ensured, ensureErr := s.mlClient.EnsureItemIngested(ctx, contentID, item.CreatorID.String()); ensureErr != nil {
		log.Printf("[notification_recipients] ensure_item_ingested_failed content_id=%s err=%v", contentID, ensureErr)
	} else if ensured != nil && !ensured.IsRankable {
		if ensured.Ingested {
			// Item exists but is not live+public -> genuinely not eligible (no retry).
			return &NotificationRecipientSelection{ModelVersion: "not_rankable"}, nil
		}
		// Item not present in feed-ml yet (race) -> signal a retry to the caller.
		return nil, errutil.ErrUnavailable
	}

	isGig := item.GigSummary != nil && strings.TrimSpace(item.GigSummary.GigID) != ""
	totalCap := defaultNotificationRecipientTotalCap
	if isGig {
		totalCap = gigNotificationRecipientTotalCap
	}
	followingLimit = normalizeRecipientLimit(followingLimit, defaultNotificationFollowingLimit, defaultNotificationFollowingLimit)
	interestLimit = normalizeRecipientLimit(interestLimit, defaultNotificationInterestLimit, defaultNotificationInterestLimit)
	totalLimit = normalizeRecipientLimit(totalLimit, totalCap, totalCap)

	selection := &NotificationRecipientSelection{}
	selectedByUser := make(map[string]*feedv1.NotificationRecipient, totalLimit)
	var rankingErr error

	followingResp, followingErr := s.mlClient.RankNotificationRecipients(ctx, mlclient.NotificationRecipientRequest{
		ContentID:      contentID,
		CreatorID:      item.CreatorID.String(),
		Surface:        feedv1.NotificationRankingSurface_NOTIFICATION_RANKING_SURFACE_NEW_POST_FOLLOWING,
		Limit:          notificationFollowingCandidatePool,
		ExcludeUserIDs: []string{item.CreatorID.String()},
	})
	if followingErr != nil {
		log.Printf("[notification_recipients] following_lane_failed content_id=%s creator_id=%s err=%v", contentID, item.CreatorID, followingErr)
		rankingErr = followingErr
	} else if followingResp != nil {
		selection.ModelVersion = strings.TrimSpace(followingResp.ModelVersion)
		selection.UsedFallbackFeatures = followingResp.UsedFallbackFeatures
		recipients, filterErr := s.filterNotificationRecipients(
			ctx,
			*item,
			followingResp.Recipients,
			followingLimit,
			feedv1.NotificationRecipientLane_NOTIFICATION_RECIPIENT_LANE_FOLLOWING,
		)
		if filterErr != nil {
			return nil, filterErr
		}
		selection.Recipients = appendLaneRecipients(selection.Recipients, selectedByUser, recipients, true)
	}

	remaining := totalLimit - len(selection.Recipients)
	if remaining > 0 {
		excludeUserIDs := make([]string, 0, len(selectedByUser)+1)
		excludeUserIDs = append(excludeUserIDs, item.CreatorID.String())
		for userID := range selectedByUser {
			excludeUserIDs = append(excludeUserIDs, userID)
		}
		interestCap := interestLimit
		if remaining < interestCap {
			interestCap = remaining
		}
		interestResp, interestErr := s.mlClient.RankNotificationRecipients(ctx, mlclient.NotificationRecipientRequest{
			ContentID:      contentID,
			CreatorID:      item.CreatorID.String(),
			Surface:        feedv1.NotificationRankingSurface_NOTIFICATION_RANKING_SURFACE_NEW_POST_INTEREST,
			Limit:          notificationInterestCandidatePool,
			ExcludeUserIDs: excludeUserIDs,
		})
		if interestErr != nil {
			log.Printf("[notification_recipients] interest_lane_failed content_id=%s creator_id=%s err=%v", contentID, item.CreatorID, interestErr)
			rankingErr = interestErr
		} else if interestResp != nil {
			if selection.ModelVersion == "" {
				selection.ModelVersion = strings.TrimSpace(interestResp.ModelVersion)
			}
			selection.UsedFallbackFeatures = selection.UsedFallbackFeatures || interestResp.UsedFallbackFeatures
			recipients, filterErr := s.filterNotificationRecipients(
				ctx,
				*item,
				interestResp.Recipients,
				interestCap,
				feedv1.NotificationRecipientLane_NOTIFICATION_RECIPIENT_LANE_INTEREST,
			)
			if filterErr != nil {
				return nil, filterErr
			}
			selection.Recipients = appendLaneRecipients(selection.Recipients, selectedByUser, recipients, false)
		}
	}

	// Gig posts: aggressively notify nearby users within their own gig radius,
	// in addition to followers + interest (pure geo, not follow/affinity gated).
	if isGig && item.Location != nil {
		remaining := totalLimit - len(selection.Recipients)
		if remaining > 0 {
			geoRecipients, geoErr := s.gigNearbyRecipients(ctx, *item, selectedByUser, remaining)
			if geoErr != nil {
				log.Printf("[notification_recipients] gig_nearby_lane_failed content_id=%s err=%v", contentID, geoErr)
				rankingErr = geoErr
			} else {
				selection.Recipients = appendLaneRecipients(selection.Recipients, selectedByUser, geoRecipients, false)
			}
		}
	}

	if len(selection.Recipients) == 0 && rankingErr != nil {
		return nil, rankingErr
	}
	if len(selection.Recipients) == 0 && selection.ModelVersion == "" {
		selection.ModelVersion = "unknown"
	}
	if len(selection.Recipients) > totalLimit {
		selection.Recipients = selection.Recipients[:totalLimit]
	}
	return selection, nil
}

// gigNearbyRecipients selects users whose own gig radius covers the gig's
// location (regardless of follow/affinity), ordered by a best-effort feed-ml
// gig-type-affinity boost and falling back to nearest-first when ML is
// unavailable. Block + eligibility filtering is applied via
// filterNotificationRecipients.
func (s *FeedService) gigNearbyRecipients(
	ctx context.Context,
	item models.FeedContent,
	selectedByUser map[string]*feedv1.NotificationRecipient,
	limit int,
) ([]*feedv1.NotificationRecipient, error) {
	if s.locationRepo == nil || item.Location == nil || limit <= 0 {
		return nil, nil
	}
	maxRadiusKm := 50.0
	if s.config != nil && s.config.MaxNearbyRadiusKm > 0 {
		maxRadiusKm = s.config.MaxNearbyRadiusKm
	}
	nearby, err := s.locationRepo.GetNearbyRecipientsWithinRadius(
		ctx,
		item.Location.Latitude,
		item.Location.Longitude,
		maxRadiusKm,
		int(defaultGigRadiusKm),
		notificationGigNearbyCandidatePool,
	)
	if err != nil {
		return nil, err
	}
	if len(nearby) == 0 {
		return nil, nil
	}

	candidateIDs := make([]string, 0, len(nearby))
	distanceByUser := make(map[string]float64, len(nearby))
	for _, r := range nearby {
		if r.UserID == uuid.Nil || r.UserID == item.CreatorID {
			continue
		}
		uid := r.UserID.String()
		if _, exists := selectedByUser[uid]; exists {
			continue
		}
		candidateIDs = append(candidateIDs, uid)
		distanceByUser[uid] = r.DistanceKm
	}
	if len(candidateIDs) == 0 {
		return nil, nil
	}

	// Best-effort ML boost by gig-type interaction affinity over the geo
	// candidate set; fall back to nearest-first ordering if ML is unavailable.
	var scored []*feedv1.ScoredNotificationRecipient
	if s.mlClient != nil {
		resp, mlErr := s.mlClient.RankNotificationRecipients(ctx, mlclient.NotificationRecipientRequest{
			ContentID:        item.ContentID,
			CreatorID:        item.CreatorID.String(),
			Surface:          feedv1.NotificationRankingSurface_NOTIFICATION_RANKING_SURFACE_NEW_GIG_NEARBY,
			Limit:            int32(len(candidateIDs)),
			CandidateUserIDs: candidateIDs,
			GigLatitude:      item.Location.Latitude,
			GigLongitude:     item.Location.Longitude,
		})
		if mlErr != nil {
			log.Printf("[notification_recipients] gig_nearby_ml_boost_failed content_id=%s err=%v", item.ContentID, mlErr)
		} else if resp != nil && len(resp.Recipients) > 0 {
			scored = resp.Recipients
		}
	}
	if scored == nil {
		// Distance fallback: nearest users score highest.
		scored = make([]*feedv1.ScoredNotificationRecipient, 0, len(candidateIDs))
		for _, uid := range candidateIDs {
			score := 1.0 - (distanceByUser[uid] / maxRadiusKm)
			if score < 0 {
				score = 0
			}
			scored = append(scored, &feedv1.ScoredNotificationRecipient{
				UserId: uid,
				Score:  score,
				Lane:   feedv1.NotificationRecipientLane_NOTIFICATION_RECIPIENT_LANE_GIG_NEARBY,
			})
		}
	}

	return s.filterNotificationRecipients(
		ctx,
		item,
		scored,
		limit,
		feedv1.NotificationRecipientLane_NOTIFICATION_RECIPIENT_LANE_GIG_NEARBY,
	)
}

func appendLaneRecipients(
	current []*feedv1.NotificationRecipient,
	selectedByUser map[string]*feedv1.NotificationRecipient,
	incoming []*feedv1.NotificationRecipient,
	replaceExisting bool,
) []*feedv1.NotificationRecipient {
	if len(incoming) == 0 {
		return current
	}
	if replaceExisting {
		for _, recipient := range incoming {
			if recipient == nil || strings.TrimSpace(recipient.GetUserId()) == "" {
				continue
			}
			selectedByUser[recipient.GetUserId()] = recipient
			current = append(current, recipient)
		}
		return current
	}
	for _, recipient := range incoming {
		if recipient == nil || strings.TrimSpace(recipient.GetUserId()) == "" {
			continue
		}
		if _, exists := selectedByUser[recipient.GetUserId()]; exists {
			continue
		}
		selectedByUser[recipient.GetUserId()] = recipient
		current = append(current, recipient)
	}
	return current
}

func (s *FeedService) filterNotificationRecipients(
	ctx context.Context,
	item models.FeedContent,
	scored []*feedv1.ScoredNotificationRecipient,
	limit int,
	lane feedv1.NotificationRecipientLane,
) ([]*feedv1.NotificationRecipient, error) {
	if len(scored) == 0 || limit <= 0 {
		return nil, nil
	}
	sort.SliceStable(scored, func(i, j int) bool {
		return scored[i].GetScore() > scored[j].GetScore()
	})

	filtered := make([]*feedv1.NotificationRecipient, 0, limit)
	for start := 0; start < len(scored) && len(filtered) < limit; start += notificationRecipientsBatchSize {
		end := start + notificationRecipientsBatchSize
		if end > len(scored) {
			end = len(scored)
		}
		for _, candidate := range scored[start:end] {
			if candidate == nil || strings.TrimSpace(candidate.GetUserId()) == "" {
				continue
			}
			userID, err := uuid.Parse(candidate.GetUserId())
			if err != nil || userID == uuid.Nil || userID == item.CreatorID {
				continue
			}
			allowed, allowErr := s.isNotificationRecipientEligible(ctx, userID, item)
			if allowErr != nil {
				return nil, allowErr
			}
			if !allowed {
				continue
			}
			filtered = append(filtered, &feedv1.NotificationRecipient{
				UserId: userID.String(),
				Score:  candidate.GetScore(),
				Lane:   lane,
			})
			if len(filtered) >= limit {
				break
			}
		}
	}
	return filtered, nil
}

func (s *FeedService) isNotificationRecipientEligible(
	ctx context.Context,
	viewerID uuid.UUID,
	item models.FeedContent,
) (bool, error) {
	if viewerID == uuid.Nil || item.CreatorID == uuid.Nil {
		return false, nil
	}
	if viewerID == item.CreatorID {
		return false, nil
	}
	blocked, err := s.isCreatorBlocked(ctx, viewerID, item.CreatorID)
	if err != nil {
		return false, err
	}
	if blocked {
		return false, nil
	}

	settings := s.loadFeedDiscoverySettings(ctx, viewerID)
	resolvedLoc, err := s.ResolveEffectiveViewerLocation(ctx, viewerID, nil)
	if err != nil {
		log.Printf("[notification_recipients] effective_location_lookup_failed viewer_id=%s err=%v", viewerID, err)
		resolvedLoc = nil
	}
	rankingLoc := freshRankingLocation(resolvedLoc)
	candidate := item
	candidate.DistanceKm = 0
	if rankingLoc != nil && candidate.Location != nil {
		candidate.DistanceKm = haversineDistance(
			rankingLoc.Latitude,
			rankingLoc.Longitude,
			candidate.Location.Latitude,
			candidate.Location.Longitude,
		)
	}
	filtered := s.applyGigRadiusPolicy([]models.FeedContent{candidate}, settings, rankingLoc)
	return len(filtered) > 0, nil
}
