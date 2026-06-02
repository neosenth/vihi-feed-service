package handler

import (
	"context"
	"log"
	"strings"

	"connectrpc.com/connect"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/localizationclient"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/middleware"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/models"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/service"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/userclient"
	"git.xsenth.com/neosenth/vihi-feed-service/pkg/errutil"
	commonv1 "git.xsenth.com/neosenth/vihi-gen-go/common/v1"
	feedv1 "git.xsenth.com/neosenth/vihi-gen-go/feed/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/feed/v1/feedv1connect"
	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	"github.com/google/uuid"
)

// FeedHandler implements the FeedService Connect-RPC handler
type FeedHandler struct {
	feedService        *service.FeedService
	userClient         *userclient.Client // optional: for resolving following IDs (InternalUserService)
	localizationClient *localizationclient.Client
}

// NewFeedHandler creates a new feed handler. userClient may be nil (following feed will be empty).
func NewFeedHandler(feedService *service.FeedService, userClient *userclient.Client, localizationClient *localizationclient.Client) *FeedHandler {
	return &FeedHandler{feedService: feedService, userClient: userClient, localizationClient: localizationClient}
}

// Ensure FeedHandler implements the interface
var _ feedv1connect.FeedServiceHandler = (*FeedHandler)(nil)

func gatewayGeoLocation(req connect.AnyRequest) *models.Location {
	return middleware.TrustedGatewayGeoLocation(req)
}

// GetFeedItem returns one canonical FeedItem payload by content_id.
func (h *FeedHandler) GetFeedItem(ctx context.Context, req *connect.Request[feedv1.GetFeedItemRequest]) (*connect.Response[feedv1.GetFeedItemResponse], error) {
	contentID := strings.TrimSpace(req.Msg.ContentId)
	if contentID == "" {
		return nil, errutil.ToConnectError(errutil.ErrInvalidInput)
	}
	var requester *uuid.UUID
	if userID, ok := middleware.GetUserID(ctx); ok && userID != uuid.Nil {
		requester = &userID
	}
	item, err := h.feedService.GetFeedContentByContentID(ctx, contentID, requester)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	items := h.feedItemsToProto(ctx, req.Msg.GetLocaleContext().GetLocale(), []models.FeedContent{*item})
	if len(items) == 0 {
		return nil, errutil.ToConnectError(errutil.ErrNotFound)
	}
	return connect.NewResponse(&feedv1.GetFeedItemResponse{Item: items[0]}), nil
}

// GetForYouFeed returns personalized For You Page feed
func (h *FeedHandler) GetForYouFeed(ctx context.Context, req *connect.Request[feedv1.GetForYouFeedRequest]) (*connect.Response[feedv1.GetForYouFeedResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	var loc *models.Location
	if req.Msg.UserLocation != nil {
		loc = protoToLocation(req.Msg.UserLocation)
	}

	page, pageSize := extractPagination(req.Msg.Pagination)

	videos, total, err := h.feedService.GetForYouFeed(ctx, userID, loc, gatewayGeoLocation(req), page, pageSize, req.Msg.IncludeSeen)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	resp := &feedv1.GetForYouFeedResponse{
		Items:      h.feedItemsToProto(ctx, req.Msg.GetLocaleContext().GetLocale(), videos),
		Pagination: createPaginationResponse(page, pageSize, total),
		SessionId:  uuid.New().String(),
	}

	return connect.NewResponse(resp), nil
}

// GetFollowingFeed returns videos from followed users
func (h *FeedHandler) GetFollowingFeed(ctx context.Context, req *connect.Request[feedv1.GetFollowingFeedRequest]) (*connect.Response[feedv1.GetFollowingFeedResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	var loc *models.Location
	if req.Msg.UserLocation != nil {
		loc = protoToLocation(req.Msg.UserLocation)
	}

	page, pageSize := extractPagination(req.Msg.Pagination)

	var followingIDs []uuid.UUID
	if h.userClient != nil {
		// Single page of up to 500 followed creators (InternalUserService.GetFollowing)
		ids, _, err := h.userClient.GetFollowing(ctx, userID, 500, 0)
		if err != nil {
			log.Printf("GetFollowingFeed: failed to get following IDs: %v", err)
			// Degrade to empty following feed
		} else {
			followingIDs = ids
		}
	}

	videos, total, hasNew, err := h.feedService.GetFollowingFeed(ctx, userID, followingIDs, loc, gatewayGeoLocation(req), page, pageSize, req.Msg.IncludeSeen)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	resp := &feedv1.GetFollowingFeedResponse{
		Items:         h.feedItemsToProto(ctx, req.Msg.GetLocaleContext().GetLocale(), videos),
		Pagination:    createPaginationResponse(page, pageSize, total),
		HasNewContent: hasNew,
	}

	return connect.NewResponse(resp), nil
}

// GetNearbyFeed returns videos near user's location
func (h *FeedHandler) GetNearbyFeed(ctx context.Context, req *connect.Request[feedv1.GetNearbyFeedRequest]) (*connect.Response[feedv1.GetNearbyFeedResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	if req.Msg.UserLocation == nil {
		return nil, errutil.ToConnectError(errutil.ErrInvalidLocation)
	}

	loc := protoToLocation(req.Msg.UserLocation)
	page, pageSize := extractPagination(req.Msg.Pagination)

	videos, total, err := h.feedService.GetNearbyFeed(ctx, userID, loc, req.Msg.RadiusKm, page, pageSize)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	resp := &feedv1.GetNearbyFeedResponse{
		Items:            h.feedItemsToProto(ctx, req.Msg.GetLocaleContext().GetLocale(), videos),
		Pagination:       createPaginationResponse(page, pageSize, total),
		TotalNearbyItems: total,
	}

	return connect.NewResponse(resp), nil
}

// GetTrendingFeed returns trending videos
func (h *FeedHandler) GetTrendingFeed(ctx context.Context, req *connect.Request[feedv1.GetTrendingFeedRequest]) (*connect.Response[feedv1.GetTrendingFeedResponse], error) {
	userID, _ := middleware.GetUserID(ctx)
	period := trendingPeriodToString(req.Msg.Period)
	page, pageSize := extractPagination(req.Msg.Pagination)

	videos, total, err := h.feedService.GetTrendingFeed(ctx, userID, period, req.Msg.CountryCode, page, pageSize)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	region := "Global"
	if req.Msg.CountryCode != "" {
		region = req.Msg.CountryCode
	}

	resp := &feedv1.GetTrendingFeedResponse{
		Items:          h.feedItemsToProto(ctx, req.Msg.GetLocaleContext().GetLocale(), videos),
		Pagination:     createPaginationResponse(page, pageSize, total),
		TrendingRegion: region,
	}

	return connect.NewResponse(resp), nil
}

// GetCreatorFeed returns videos from a specific creator (FeedContent with engagement + interaction state).
func (h *FeedHandler) GetCreatorFeed(ctx context.Context, req *connect.Request[feedv1.GetCreatorFeedRequest]) (*connect.Response[feedv1.GetCreatorFeedResponse], error) {
	viewerID, _ := middleware.GetUserID(ctx)
	creatorID, err := uuid.Parse(req.Msg.CreatorId)
	if err != nil {
		return nil, errutil.ToConnectError(errutil.ErrInvalidInput)
	}
	page, pageSize := extractPagination(req.Msg.Pagination)
	offset := (page - 1) * pageSize
	videos, total, _, err := h.feedService.GetCreatorFeed(ctx, viewerID, creatorID, pageSize, offset)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	resp := &feedv1.GetCreatorFeedResponse{
		Items:      h.feedItemsToProto(ctx, req.Msg.GetLocaleContext().GetLocale(), videos),
		Pagination: createPaginationResponse(page, pageSize, total),
	}
	return connect.NewResponse(resp), nil
}

func (h *FeedHandler) GetDiscoverHome(ctx context.Context, req *connect.Request[feedv1.GetDiscoverHomeRequest]) (*connect.Response[feedv1.GetDiscoverHomeResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	var loc *models.Location
	if req.Msg.UserLocation != nil {
		loc = protoToLocation(req.Msg.UserLocation)
	}

	_, pageSize := extractPagination(req.Msg.Pagination)
	home, err := h.feedService.GetDiscoverHome(ctx, userID, loc, gatewayGeoLocation(req), pageSize)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&feedv1.GetDiscoverHomeResponse{
		Sections: h.discoverSectionsToProto(ctx, req.Msg.GetLocaleContext().GetLocale(), home.Sections),
		Notice:   discoverNoticeToProto(home.Notice),
	}), nil
}

func (h *FeedHandler) GetDiscoverSection(ctx context.Context, req *connect.Request[feedv1.GetDiscoverSectionRequest]) (*connect.Response[feedv1.GetDiscoverSectionResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	var loc *models.Location
	if req.Msg.UserLocation != nil {
		loc = protoToLocation(req.Msg.UserLocation)
	}

	sectionType := discoverSectionTypeFromProto(req.Msg.SectionType)
	if sectionType == "" {
		return nil, errutil.ToConnectError(errutil.ErrInvalidInput)
	}
	page, pageSize := extractPagination(req.Msg.Pagination)
	sectionPage, err := h.feedService.GetDiscoverSection(ctx, userID, sectionType, loc, gatewayGeoLocation(req), page, pageSize)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&feedv1.GetDiscoverSectionResponse{
		Section:    h.discoverSectionToProto(ctx, req.Msg.GetLocaleContext().GetLocale(), sectionPage.Section),
		Pagination: createPaginationResponse(page, pageSize, sectionPage.Total),
		Notice:     discoverNoticeToProto(sectionPage.Notice),
	}), nil
}

// GetBookmarkFeed returns the current user's bookmarked videos (Saved tab).
func (h *FeedHandler) GetBookmarkFeed(ctx context.Context, req *connect.Request[feedv1.GetBookmarkFeedRequest]) (*connect.Response[feedv1.GetBookmarkFeedResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}
	page, pageSize := extractPagination(req.Msg.Pagination)
	var collectionID *string
	if req.Msg.CollectionId != "" {
		collectionID = &req.Msg.CollectionId
	}
	videos, total, err := h.feedService.GetBookmarkFeed(ctx, userID, page, pageSize, collectionID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&feedv1.GetBookmarkFeedResponse{
		Items:      h.feedItemsToProto(ctx, req.Msg.GetLocaleContext().GetLocale(), videos),
		Pagination: createPaginationResponse(page, pageSize, total),
	}), nil
}

// GetGigPostedFeed returns videos for gigs posted by creator_id (Gigs Posted tab).
func (h *FeedHandler) GetGigPostedFeed(ctx context.Context, req *connect.Request[feedv1.GetGigPostedFeedRequest]) (*connect.Response[feedv1.GetGigPostedFeedResponse], error) {
	requestingUserID := middleware.MustGetUserID(ctx)
	if requestingUserID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}
	creatorID, err := uuid.Parse(req.Msg.CreatorId)
	if err != nil || req.Msg.CreatorId == "" {
		return nil, errutil.ToConnectError(errutil.ErrInvalidInput)
	}
	page, pageSize := extractPagination(req.Msg.Pagination)
	statusFilter := ""
	if req.Msg.StatusFilter != nil {
		statusFilter = *req.Msg.StatusFilter
	}
	videos, total, err := h.feedService.GetGigPostedFeed(ctx, creatorID, requestingUserID, page, pageSize, statusFilter)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&feedv1.GetGigPostedFeedResponse{
		Items:      h.feedItemsToProto(ctx, req.Msg.GetLocaleContext().GetLocale(), videos),
		Pagination: createPaginationResponse(page, pageSize, total),
	}), nil
}

// GetGigDoneFeed returns videos for gigs completed by user_id as the hired pro on someone else's gig (Gigs Done tab).
func (h *FeedHandler) GetGigDoneFeed(ctx context.Context, req *connect.Request[feedv1.GetGigDoneFeedRequest]) (*connect.Response[feedv1.GetGigDoneFeedResponse], error) {
	requestingUserID := middleware.MustGetUserID(ctx)
	if requestingUserID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}
	userID, err := uuid.Parse(req.Msg.UserId)
	if err != nil || req.Msg.UserId == "" {
		return nil, errutil.ToConnectError(errutil.ErrInvalidInput)
	}
	page, pageSize := extractPagination(req.Msg.Pagination)
	statusFilter := ""
	if req.Msg.StatusFilter != nil {
		statusFilter = *req.Msg.StatusFilter
	}
	videos, total, err := h.feedService.GetGigDoneFeed(ctx, userID, requestingUserID, page, pageSize, statusFilter)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&feedv1.GetGigDoneFeedResponse{
		Items:      h.feedItemsToProto(ctx, req.Msg.GetLocaleContext().GetLocale(), videos),
		Pagination: createPaginationResponse(page, pageSize, total),
	}), nil
}

// GetContentByHashtag returns content with the given hashtag (FeedItem with engagement + interaction state).
func (h *FeedHandler) GetContentByHashtag(ctx context.Context, req *connect.Request[feedv1.GetContentByHashtagRequest]) (*connect.Response[feedv1.GetContentByHashtagResponse], error) {
	userID, _ := middleware.GetUserID(ctx)
	page, pageSize := extractPagination(req.Msg.Pagination)
	hashtag := req.Msg.Hashtag
	if hashtag == "" {
		return nil, errutil.ToConnectError(errutil.ErrInvalidInput)
	}
	offset := (page - 1) * pageSize
	videos, total, err := h.feedService.GetContentByHashtag(ctx, userID, hashtag, pageSize, offset)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&feedv1.GetContentByHashtagResponse{
		Items:      h.feedItemsToProto(ctx, req.Msg.GetLocaleContext().GetLocale(), videos),
		TotalCount: total,
		Pagination: createPaginationResponse(page, pageSize, total),
	}), nil
}

// GetContentByLocation returns content near the given location.
func (h *FeedHandler) GetContentByLocation(ctx context.Context, req *connect.Request[feedv1.GetContentByLocationRequest]) (*connect.Response[feedv1.GetContentByLocationResponse], error) {
	userID, _ := middleware.GetUserID(ctx)
	if req.Msg.Latitude < -90 || req.Msg.Latitude > 90 || req.Msg.Longitude < -180 || req.Msg.Longitude > 180 {
		return nil, errutil.ToConnectError(errutil.ErrInvalidLocation)
	}
	page, pageSize := extractPagination(req.Msg.Pagination)
	radiusKm := req.Msg.RadiusKm
	if radiusKm <= 0 {
		radiusKm = 10
	}
	offset := (page - 1) * pageSize
	videos, total, err := h.feedService.GetContentByLocation(ctx, userID, req.Msg.Latitude, req.Msg.Longitude, radiusKm, pageSize, offset)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&feedv1.GetContentByLocationResponse{
		Items:      h.feedItemsToProto(ctx, req.Msg.GetLocaleContext().GetLocale(), videos),
		TotalCount: total,
		Pagination: createPaginationResponse(page, pageSize, total),
	}), nil
}

// SearchContent returns content matching the query.
func (h *FeedHandler) SearchContent(ctx context.Context, req *connect.Request[feedv1.SearchContentRequest]) (*connect.Response[feedv1.SearchContentResponse], error) {
	userID, _ := middleware.GetUserID(ctx)
	if strings.TrimSpace(req.Msg.Query) == "" {
		return nil, errutil.ToConnectError(errutil.ErrInvalidInput)
	}
	page, pageSize := extractPagination(req.Msg.Pagination)
	offset := (page - 1) * pageSize
	videos, total, err := h.feedService.SearchContent(ctx, userID, req.Msg.Query, pageSize, offset)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&feedv1.SearchContentResponse{
		Items:      h.feedItemsToProto(ctx, req.Msg.GetLocaleContext().GetLocale(), videos),
		TotalCount: total,
		Pagination: createPaginationResponse(page, pageSize, total),
	}), nil
}

// SearchHashtags returns hashtags matching the query.
func (h *FeedHandler) SearchHashtags(ctx context.Context, req *connect.Request[feedv1.SearchHashtagsRequest]) (*connect.Response[feedv1.SearchHashtagsResponse], error) {
	limit := req.Msg.Limit
	if limit <= 0 {
		limit = 20
	}
	if limit > 100 {
		limit = 100
	}
	hashtags, total, err := h.feedService.SearchHashtags(ctx, req.Msg.Query, limit)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	out := make([]*feedv1.HashtagSummary, 0, len(hashtags))
	for _, ht := range hashtags {
		if ht == nil {
			continue
		}
		id := uuid.NewSHA1(uuid.NameSpaceURL, []byte(strings.ToLower(strings.TrimSpace(ht.Name))))
		out = append(out, &feedv1.HashtagSummary{
			Id:       id.String(),
			Name:     ht.Name,
			UseCount: ht.UseCount,
		})
	}
	return connect.NewResponse(&feedv1.SearchHashtagsResponse{
		Hashtags:   out,
		TotalCount: total,
	}), nil
}

// UpdateLocation updates user's current location
func (h *FeedHandler) UpdateLocation(ctx context.Context, req *connect.Request[feedv1.UpdateLocationRequest]) (*connect.Response[feedv1.UpdateLocationResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	if req.Msg.Location == nil {
		return nil, errutil.ToConnectError(errutil.ErrInvalidLocation)
	}

	loc := protoToLocation(req.Msg.Location)
	if err := h.feedService.UpdateUserLocation(ctx, userID, loc); err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&feedv1.UpdateLocationResponse{
		Success:  true,
		Location: req.Msg.Location,
	}), nil
}

// MarkContentSeen marks content as seen.
func (h *FeedHandler) MarkContentSeen(ctx context.Context, req *connect.Request[feedv1.MarkContentSeenRequest]) (*connect.Response[feedv1.MarkContentSeenResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	contentID := strings.TrimSpace(req.Msg.ContentId)
	if contentID == "" {
		return nil, errutil.ToConnectError(errutil.ErrInvalidInput)
	}
	if req.Msg.WatchTimeMs < 0 || req.Msg.WatchPercentage < 0 || req.Msg.WatchPercentage > 1 {
		return nil, errutil.ToConnectError(errutil.ErrInvalidInput)
	}

	if err := h.feedService.MarkContentSeen(ctx, userID, contentID, int(req.Msg.WatchTimeMs), float64(req.Msg.WatchPercentage)); err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&feedv1.MarkContentSeenResponse{Success: true}), nil
}

// BatchMarkContentSeen marks multiple content items as seen.
func (h *FeedHandler) BatchMarkContentSeen(ctx context.Context, req *connect.Request[feedv1.BatchMarkContentSeenRequest]) (*connect.Response[feedv1.BatchMarkContentSeenResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	items := make([]models.SeenContent, 0, len(req.Msg.Items))
	for _, item := range req.Msg.Items {
		contentID := strings.TrimSpace(item.ContentId)
		if contentID == "" {
			return nil, errutil.ToConnectError(errutil.ErrInvalidInput)
		}
		if item.WatchTimeMs < 0 || item.WatchPercentage < 0 || item.WatchPercentage > 1 {
			return nil, errutil.ToConnectError(errutil.ErrInvalidInput)
		}
		items = append(items, models.SeenContent{
			UserID:          userID,
			ContentID:       contentID,
			WatchTimeMs:     int(item.WatchTimeMs),
			WatchPercentage: float64(item.WatchPercentage),
		})
	}

	count, err := h.feedService.BatchMarkContentSeen(ctx, items)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&feedv1.BatchMarkContentSeenResponse{
		MarkedCount: int32(count),
	}), nil
}

// HideContent hides content from feeds.
func (h *FeedHandler) HideContent(ctx context.Context, req *connect.Request[feedv1.HideContentRequest]) (*connect.Response[feedv1.HideContentResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	contentID := strings.TrimSpace(req.Msg.ContentId)
	if contentID == "" {
		return nil, errutil.ToConnectError(errutil.ErrInvalidInput)
	}
	if err := h.feedService.HideVideo(ctx, userID, contentID, req.Msg.Reason); err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&feedv1.HideContentResponse{Success: true}), nil
}

// NotInterested marks content as not interested
func (h *FeedHandler) NotInterested(ctx context.Context, req *connect.Request[feedv1.NotInterestedRequest]) (*connect.Response[feedv1.NotInterestedResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	contentType := contentTypeToString(req.Msg.ContentType)
	contentID := strings.TrimSpace(req.Msg.ContentId)
	if contentID == "" {
		return nil, errutil.ToConnectError(errutil.ErrInvalidInput)
	}
	if contentType == models.ContentTypeVideo || contentType == models.ContentTypeCreator {
		if _, err := uuid.Parse(contentID); err != nil {
			return nil, errutil.ToConnectError(errutil.ErrInvalidInput)
		}
	}
	if err := h.feedService.NotInterested(ctx, userID, contentType, contentID, req.Msg.Reason); err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&feedv1.NotInterestedResponse{Success: true}), nil
}

// RefreshFeed forces a feed refresh
func (h *FeedHandler) RefreshFeed(ctx context.Context, req *connect.Request[feedv1.RefreshFeedRequest]) (*connect.Response[feedv1.RefreshFeedResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	feedType := feedTypeToString(req.Msg.FeedType)
	if err := h.feedService.RefreshFeed(ctx, userID, feedType); err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&feedv1.RefreshFeedResponse{
		Success: true,
		Message: "Feed refreshed",
	}), nil
}

// Helper functions

func protoToLocation(loc *feedv1.Location) *models.Location {
	if loc == nil {
		return nil
	}
	return &models.Location{
		Latitude:    loc.Latitude,
		Longitude:   loc.Longitude,
		PlaceName:   loc.PlaceName,
		City:        loc.City,
		Country:     loc.Country,
		CountryCode: loc.CountryCode,
	}
}

func locationToProto(loc *models.Location) *feedv1.Location {
	if loc == nil {
		return nil
	}
	return &feedv1.Location{
		Latitude:    loc.Latitude,
		Longitude:   loc.Longitude,
		PlaceName:   loc.PlaceName,
		City:        loc.City,
		Country:     loc.Country,
		CountryCode: loc.CountryCode,
	}
}

func (h *FeedHandler) discoverSectionsToProto(ctx context.Context, locale string, sections []models.DiscoverSection) []*feedv1.DiscoverSection {
	out := make([]*feedv1.DiscoverSection, 0, len(sections))
	for _, section := range sections {
		out = append(out, h.discoverSectionToProto(ctx, locale, section))
	}
	return out
}

func (h *FeedHandler) discoverSectionToProto(ctx context.Context, locale string, section models.DiscoverSection) *feedv1.DiscoverSection {
	if section.Type == "" {
		return nil
	}
	out := &feedv1.DiscoverSection{
		Type:    discoverSectionTypeToProto(section.Type),
		Title:   section.Title,
		HasMore: section.HasMore,
	}
	if len(section.FeedItems) > 0 {
		out.FeedItems = h.feedItemsToProto(ctx, locale, section.FeedItems)
	}
	if len(section.Creators) > 0 {
		out.Creators = creatorSummariesToProto(section.Creators)
	}
	if len(section.Hashtags) > 0 {
		out.Hashtags = hashtagSummariesToProto(section.Hashtags)
	}
	if len(section.SearchQueries) > 0 {
		out.SearchQueries = searchQuerySummariesToProto(section.SearchQueries)
	}
	return out
}

func creatorSummariesToProto(creators []models.CreatorSummary) []*feedv1.CreatorSummary {
	out := make([]*feedv1.CreatorSummary, 0, len(creators))
	for _, creator := range creators {
		out = append(out, &feedv1.CreatorSummary{
			Id:            creator.ID.String(),
			Username:      creator.Username,
			DisplayName:   creator.DisplayName,
			AvatarUrl:     creator.AvatarURL,
			IsFollowing:   creator.IsFollowing,
			FollowsViewer: creator.FollowsViewer,
		})
	}
	return out
}

func searchQuerySummariesToProto(searchQueries []models.SearchQuerySummary) []*feedv1.SearchQuerySummary {
	out := make([]*feedv1.SearchQuerySummary, 0, len(searchQueries))
	for _, query := range searchQueries {
		out = append(out, &feedv1.SearchQuerySummary{
			Query:    query.Query,
			UseCount: query.UseCount,
		})
	}
	return out
}

func hashtagSummariesToProto(hashtags []models.HashtagSummary) []*feedv1.HashtagSummary {
	out := make([]*feedv1.HashtagSummary, 0, len(hashtags))
	for _, hashtag := range hashtags {
		out = append(out, &feedv1.HashtagSummary{
			Id:       hashtag.ID,
			Name:     hashtag.Name,
			UseCount: hashtag.UseCount,
		})
	}
	return out
}

func discoverNoticeToProto(notice *models.DiscoverHomeNotice) *feedv1.DiscoverHomeNotice {
	if notice == nil {
		return nil
	}
	return &feedv1.DiscoverHomeNotice{
		Type:    discoverNoticeTypeToProto(notice.Type),
		Title:   notice.Title,
		Message: notice.Message,
	}
}

func discoverSectionTypeFromProto(sectionType feedv1.DiscoverSectionType) string {
	switch sectionType {
	case feedv1.DiscoverSectionType_DISCOVER_SECTION_TYPE_RECOMMENDED:
		return models.DiscoverSectionRecommended
	case feedv1.DiscoverSectionType_DISCOVER_SECTION_TYPE_URGENT_GIGS:
		return models.DiscoverSectionUrgentGigs
	case feedv1.DiscoverSectionType_DISCOVER_SECTION_TYPE_NEARBY_GIGS:
		return models.DiscoverSectionNearbyGigs
	case feedv1.DiscoverSectionType_DISCOVER_SECTION_TYPE_REMOTE_AND_HYBRID_GIGS:
		return models.DiscoverSectionRemoteAndHybridGigs
	case feedv1.DiscoverSectionType_DISCOVER_SECTION_TYPE_VIDEOS:
		return models.DiscoverSectionVideos
	case feedv1.DiscoverSectionType_DISCOVER_SECTION_TYPE_PEOPLE:
		return models.DiscoverSectionPeople
	case feedv1.DiscoverSectionType_DISCOVER_SECTION_TYPE_TOPICS:
		return models.DiscoverSectionTopics
	default:
		return ""
	}
}

func discoverSectionTypeToProto(sectionType string) feedv1.DiscoverSectionType {
	switch sectionType {
	case models.DiscoverSectionRecommended:
		return feedv1.DiscoverSectionType_DISCOVER_SECTION_TYPE_RECOMMENDED
	case models.DiscoverSectionUrgentGigs:
		return feedv1.DiscoverSectionType_DISCOVER_SECTION_TYPE_URGENT_GIGS
	case models.DiscoverSectionNearbyGigs:
		return feedv1.DiscoverSectionType_DISCOVER_SECTION_TYPE_NEARBY_GIGS
	case models.DiscoverSectionRemoteAndHybridGigs:
		return feedv1.DiscoverSectionType_DISCOVER_SECTION_TYPE_REMOTE_AND_HYBRID_GIGS
	case models.DiscoverSectionVideos:
		return feedv1.DiscoverSectionType_DISCOVER_SECTION_TYPE_VIDEOS
	case models.DiscoverSectionPeople:
		return feedv1.DiscoverSectionType_DISCOVER_SECTION_TYPE_PEOPLE
	case models.DiscoverSectionTopics:
		return feedv1.DiscoverSectionType_DISCOVER_SECTION_TYPE_TOPICS
	default:
		return feedv1.DiscoverSectionType_DISCOVER_SECTION_TYPE_UNSPECIFIED
	}
}

func discoverNoticeTypeToProto(noticeType string) feedv1.DiscoverHomeNoticeType {
	switch noticeType {
	case models.DiscoverNoticeMissingLocation:
		return feedv1.DiscoverHomeNoticeType_DISCOVER_HOME_NOTICE_TYPE_MISSING_LOCATION
	case models.DiscoverNoticeLocationStale:
		return feedv1.DiscoverHomeNoticeType_DISCOVER_HOME_NOTICE_TYPE_LOCATION_STALE
	case models.DiscoverNoticeNoNearbyGigs:
		return feedv1.DiscoverHomeNoticeType_DISCOVER_HOME_NOTICE_TYPE_NO_NEARBY_GIGS
	default:
		return feedv1.DiscoverHomeNoticeType_DISCOVER_HOME_NOTICE_TYPE_UNSPECIFIED
	}
}

func (h *FeedHandler) feedItemsToProto(ctx context.Context, locale string, videos []models.FeedContent) []*feedv1.FeedItem {
	items := feedItemsToProto(videos)
	h.applyLocalizedText(ctx, locale, items)
	return items
}

func (h *FeedHandler) applyLocalizedText(ctx context.Context, locale string, items []*feedv1.FeedItem) {
	if h.localizationClient == nil || strings.TrimSpace(locale) == "" || len(items) == 0 {
		return
	}
	keys := make([]localizationclient.ResourceKey, 0, len(items)*2)
	for _, item := range items {
		if item == nil {
			continue
		}
		if item.GetContentId() != "" {
			keys = append(keys, localizationclient.ResourceKey{
				ResourceType: "content",
				ResourceID:   item.GetContentId(),
				FieldName:    "body",
			})
		}
		if item.GetGig() != nil && item.GetGig().GetGigId() != "" {
			keys = append(keys, localizationclient.ResourceKey{
				ResourceType: "gig",
				ResourceID:   item.GetGig().GetGigId(),
				FieldName:    "title",
			})
		}
	}
	resolved, err := h.localizationClient.BatchResolveText(ctx, locale, keys)
	if err != nil {
		log.Printf("Feed: localization resolution failed for locale %q: %v", locale, err)
		return
	}
	for _, item := range items {
		if item == nil {
			continue
		}
		if text := resolved[localizationclient.ResourceKey{ResourceType: "content", ResourceID: item.GetContentId(), FieldName: "body"}]; hasLocalizedText(text) {
			item.Body = text
		}
		if item.GetGig() != nil {
			if text := resolved[localizationclient.ResourceKey{ResourceType: "gig", ResourceID: item.GetGig().GetGigId(), FieldName: "title"}]; hasLocalizedText(text) {
				item.Gig.Title = text
			}
		}
	}
}

func hasLocalizedText(text *commonv1.LocalizedText) bool {
	return text != nil && (strings.TrimSpace(text.GetSourceText()) != "" || strings.TrimSpace(text.GetDisplayText()) != "")
}

func feedItemsToProto(videos []models.FeedContent) []*feedv1.FeedItem {
	result := make([]*feedv1.FeedItem, len(videos))
	for i, v := range videos {
		result[i] = &feedv1.FeedItem{
			HeroMediaAssetId:   v.HeroMediaAssetID.String(),
			ContentId:          v.ContentID,
			ContentType:        v.ContentType,
			VisibilityState:    v.VisibilityState,
			CreatorId:          v.CreatorID.String(),
			Location:           locationToProto(v.Location),
			DistanceKm:         publicDistanceKm(v),
			ViewCount:          v.ViewCount,
			LikeCount:          v.LikeCount,
			CommentCount:       v.CommentCount,
			ShareCount:         v.ShareCount,
			BookmarkCount:      v.BookmarkCount,
			IsLiked:            v.IsLiked,
			IsBookmarked:       v.IsBookmarked,
			IsFollowingCreator: v.IsFollowingCreator,
			IsCommented:        v.IsCommented,
			Hashtags:           v.Hashtags,
			CreatedAt:          v.CreatedAt.Unix(),
			PublishedAt:        v.PublishedAt.Unix(),
		}
		if v.Creator != nil {
			result[i].Creator = &feedv1.CreatorSummary{
				Id:            v.Creator.ID.String(),
				Username:      v.Creator.Username,
				DisplayName:   v.Creator.DisplayName,
				AvatarUrl:     v.Creator.AvatarURL,
				IsFollowing:   v.Creator.IsFollowing || v.IsFollowingCreator,
				FollowsViewer: v.Creator.FollowsViewer,
			}
		}
		// Flattened playback fields.
		if v.HeroMediaSummary != nil {
			if v.HeroMediaSummary.HlsUrl != "" {
				result[i].HlsUrl = &v.HeroMediaSummary.HlsUrl
			}
			if v.HeroMediaSummary.ThumbnailUrl != "" {
				result[i].ThumbnailUrl = &v.HeroMediaSummary.ThumbnailUrl
			}
			if v.HeroMediaSummary.Body != "" {
				result[i].Body = localizedText(v.HeroMediaSummary.Body, v.HeroMediaSummary.BodyLocale)
			}
		}
		if v.FeedReason != nil {
			result[i].FeedReason = &feedv1.FeedReason{
				Type:        feedReasonTypeToProto(v.FeedReason.Type),
				Description: v.FeedReason.Description,
			}
		}
		if v.Sound != nil {
			result[i].Sound = &feedv1.SoundInfo{
				Id:       v.Sound.ID.String(),
				Title:    v.Sound.Title,
				Artist:   v.Sound.Artist,
				CoverUrl: v.Sound.CoverURL,
				UseCount: v.Sound.UseCount,
			}
		}
		if v.Visibility != "" {
			result[i].Visibility = &v.Visibility
		}
		if v.HeroMediaStatus != "" {
			result[i].HeroMediaStatus = &v.HeroMediaStatus
		}
		if v.GigSummary != nil {
			result[i].Gig = gigSummaryToProto(v.GigSummary)
		}
	}
	return result
}

func publicDistanceKm(video models.FeedContent) float64 {
	if video.GigSummary != nil || strings.EqualFold(strings.TrimSpace(video.ContentType), "gig_post") {
		return video.DistanceKm
	}
	return 0
}

func gigSummaryToProto(j *models.GigSummary) *feedv1.GigSummary {
	if j == nil {
		return nil
	}
	return &feedv1.GigSummary{
		GigId:          j.GigID,
		Title:          localizedText(j.Title, ""),
		EstimatedPrice: j.EstimatedPrice,
		AcceptedPrice:  j.AcceptedPrice,
		Currency:       j.Currency,
		GigStatus:      j.GigStatus,
		QuoteCount:     j.QuoteCount,
		GigType:        protoGigType(j.GigType),
		LocationName:   j.LocationName,
		Urgency:        protoGigUrgency(j.Urgency),
		HasQuote:       j.HasQuote,
		MyQuoteId:      j.MyQuoteID,
		CanQuote:       j.CanQuote,
	}
}

func localizedText(text string, locale string) *commonv1.LocalizedText {
	text = strings.TrimSpace(text)
	locale = strings.TrimSpace(locale)
	if text == "" {
		return nil
	}
	return &commonv1.LocalizedText{
		SourceLocale:  locale,
		DisplayLocale: locale,
		SourceText:    text,
		DisplayText:   text,
		Availability:  commonv1.TranslationAvailability_TRANSLATION_AVAILABILITY_SOURCE,
	}
}

func protoGigType(value string) gigv1.GigType {
	switch strings.TrimSpace(strings.ToLower(value)) {
	case "onsite":
		return gigv1.GigType_GIG_TYPE_ONSITE
	case "remote":
		return gigv1.GigType_GIG_TYPE_REMOTE
	case "hybrid":
		return gigv1.GigType_GIG_TYPE_HYBRID
	default:
		return gigv1.GigType_GIG_TYPE_UNSPECIFIED
	}
}

func protoGigUrgency(value string) gigv1.GigUrgency {
	switch strings.TrimSpace(strings.ToLower(value)) {
	case "regular":
		return gigv1.GigUrgency_GIG_URGENCY_REGULAR
	case "high_priority":
		return gigv1.GigUrgency_GIG_URGENCY_HIGH_PRIORITY
	case "urgent":
		return gigv1.GigUrgency_GIG_URGENCY_URGENT
	default:
		return gigv1.GigUrgency_GIG_URGENCY_UNSPECIFIED
	}
}

func extractPagination(p *commonv1.PaginationRequest) (int, int) {
	if p == nil {
		return 1, 20
	}
	page := int(p.Page)
	pageSize := int(p.PageSize)
	if page < 1 {
		page = 1
	}
	if pageSize < 1 {
		pageSize = 20
	}
	if pageSize > 50 {
		pageSize = 50
	}
	return page, pageSize
}

func createPaginationResponse(page, pageSize int, total int64) *commonv1.PaginationResponse {
	if pageSize < 1 {
		pageSize = 1
	}
	totalPages := int32(total) / int32(pageSize)
	if int32(total)%int32(pageSize) > 0 {
		totalPages++
	}
	return &commonv1.PaginationResponse{
		Page:        int32(page),
		PageSize:    int32(pageSize),
		TotalPages:  totalPages,
		TotalItems:  total,
		HasNext:     int32(page) < totalPages,
		HasPrevious: page > 1,
	}
}

func trendingPeriodToString(p feedv1.TrendingPeriod) string {
	switch p {
	case feedv1.TrendingPeriod_TRENDING_PERIOD_HOURLY:
		return models.TrendingPeriodHourly
	case feedv1.TrendingPeriod_TRENDING_PERIOD_DAILY:
		return models.TrendingPeriodDaily
	case feedv1.TrendingPeriod_TRENDING_PERIOD_WEEKLY:
		return models.TrendingPeriodWeekly
	case feedv1.TrendingPeriod_TRENDING_PERIOD_MONTHLY:
		return models.TrendingPeriodMonthly
	default:
		return models.TrendingPeriodDaily
	}
}

func feedTypeToString(t feedv1.FeedType) string {
	switch t {
	case feedv1.FeedType_FEED_TYPE_FOR_YOU:
		return models.FeedTypeFYP
	case feedv1.FeedType_FEED_TYPE_FOLLOWING:
		return models.FeedTypeFollowing
	case feedv1.FeedType_FEED_TYPE_NEARBY:
		return models.FeedTypeNearby
	case feedv1.FeedType_FEED_TYPE_TRENDING:
		return models.FeedTypeTrending
	default:
		return models.FeedTypeFYP
	}
}

func contentTypeToString(t feedv1.ContentType) string {
	switch t {
	case feedv1.ContentType_CONTENT_TYPE_VIDEO:
		return models.ContentTypeVideo
	case feedv1.ContentType_CONTENT_TYPE_CREATOR:
		return models.ContentTypeCreator
	case feedv1.ContentType_CONTENT_TYPE_HASHTAG:
		return models.ContentTypeHashtag
	case feedv1.ContentType_CONTENT_TYPE_SOUND:
		return models.ContentTypeSound
	case feedv1.ContentType_CONTENT_TYPE_CATEGORY:
		return models.ContentTypeCategory
	default:
		return models.ContentTypeVideo
	}
}

func feedReasonTypeToProto(t string) feedv1.FeedReasonType {
	switch t {
	case models.FeedReasonFollowing:
		return feedv1.FeedReasonType_FEED_REASON_TYPE_FOLLOWING
	case models.FeedReasonNearby:
		return feedv1.FeedReasonType_FEED_REASON_TYPE_NEARBY
	case models.FeedReasonTrending:
		return feedv1.FeedReasonType_FEED_REASON_TYPE_TRENDING
	case models.FeedReasonSimilarContent:
		return feedv1.FeedReasonType_FEED_REASON_TYPE_SIMILAR_CONTENT
	case models.FeedReasonSimilarUsers:
		return feedv1.FeedReasonType_FEED_REASON_TYPE_SIMILAR_USERS
	case models.FeedReasonHashtag:
		return feedv1.FeedReasonType_FEED_REASON_TYPE_HASHTAG
	case models.FeedReasonSound:
		return feedv1.FeedReasonType_FEED_REASON_TYPE_SOUND
	case models.FeedReasonCreator:
		return feedv1.FeedReasonType_FEED_REASON_TYPE_CREATOR
	case models.FeedReasonNewCreator:
		return feedv1.FeedReasonType_FEED_REASON_TYPE_NEW_CREATOR
	default:
		return feedv1.FeedReasonType_FEED_REASON_TYPE_UNSPECIFIED
	}
}
