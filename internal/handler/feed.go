package handler

import (
	"context"
	"errors"
	"log"
	"strings"

	"connectrpc.com/connect"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/middleware"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/models"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/service"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/userclient"
	"git.xsenth.com/neosenth/vihi-feed-service/pkg/errutil"
	commonv1 "git.xsenth.com/neosenth/vihi-gen-go/common/v1"
	feedv1 "git.xsenth.com/neosenth/vihi-gen-go/feed/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/feed/v1/feedv1connect"
	"github.com/google/uuid"
)

// FeedHandler implements the FeedService Connect-RPC handler
type FeedHandler struct {
	feedService *service.FeedService
	userClient  *userclient.Client // optional: for resolving following IDs (InternalUserService)
}

// NewFeedHandler creates a new feed handler. userClient may be nil (following feed will be empty).
func NewFeedHandler(feedService *service.FeedService, userClient *userclient.Client) *FeedHandler {
	return &FeedHandler{feedService: feedService, userClient: userClient}
}

// Ensure FeedHandler implements the interface
var _ feedv1connect.FeedServiceHandler = (*FeedHandler)(nil)

// GetFeedVideo returns one canonical FeedVideo payload by video_id.
func (h *FeedHandler) GetFeedVideo(ctx context.Context, req *connect.Request[feedv1.GetFeedVideoRequest]) (*connect.Response[feedv1.GetFeedVideoResponse], error) {
	videoID, err := uuid.Parse(req.Msg.VideoId)
	if err != nil {
		return nil, errutil.ToConnectError(errutil.ErrInvalidInput)
	}
	var requester *uuid.UUID
	if userID, ok := middleware.GetUserID(ctx); ok && userID != uuid.Nil {
		requester = &userID
	}
	video, err := h.feedService.GetFeedVideoByVideoID(ctx, videoID, requester)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	videos := feedVideosToProto([]models.FeedVideo{*video})
	if len(videos) == 0 {
		return nil, errutil.ToConnectError(errutil.ErrNotFound)
	}
	return connect.NewResponse(&feedv1.GetFeedVideoResponse{Video: videos[0]}), nil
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

	videos, total, err := h.feedService.GetForYouFeed(ctx, userID, loc, page, pageSize, req.Msg.IncludeSeen)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	resp := &feedv1.GetForYouFeedResponse{
		Videos:     feedVideosToProto(videos),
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

	videos, total, hasNew, err := h.feedService.GetFollowingFeed(ctx, userID, followingIDs, page, pageSize, req.Msg.IncludeSeen)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	resp := &feedv1.GetFollowingFeedResponse{
		Videos:        feedVideosToProto(videos),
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
		Videos:            feedVideosToProto(videos),
		Pagination:        createPaginationResponse(page, pageSize, total),
		TotalNearbyVideos: total,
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
		Videos:         feedVideosToProto(videos),
		Pagination:     createPaginationResponse(page, pageSize, total),
		TrendingRegion: region,
	}

	return connect.NewResponse(resp), nil
}

// GetCategoryFeed returns videos by category
func (h *FeedHandler) GetCategoryFeed(ctx context.Context, req *connect.Request[feedv1.GetCategoryFeedRequest]) (*connect.Response[feedv1.GetCategoryFeedResponse], error) {
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("GetCategoryFeed is not implemented"))
}

// GetSoundFeed returns videos using a specific sound
func (h *FeedHandler) GetSoundFeed(ctx context.Context, req *connect.Request[feedv1.GetSoundFeedRequest]) (*connect.Response[feedv1.GetSoundFeedResponse], error) {
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("GetSoundFeed is not implemented"))
}

// GetHashtagFeed returns videos with a specific hashtag
func (h *FeedHandler) GetHashtagFeed(ctx context.Context, req *connect.Request[feedv1.GetHashtagFeedRequest]) (*connect.Response[feedv1.GetHashtagFeedResponse], error) {
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("GetHashtagFeed is not implemented"))
}

// GetCreatorFeed returns videos from a specific creator (FeedVideo with engagement + interaction state).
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
		Videos:     feedVideosToProto(videos),
		Pagination: createPaginationResponse(page, pageSize, total),
	}
	return connect.NewResponse(resp), nil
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
		Videos:     feedVideosToProto(videos),
		Pagination: createPaginationResponse(page, pageSize, total),
	}), nil
}

// GetJobPostedFeed returns videos for jobs posted by creator_id (Jobs Posted tab).
func (h *FeedHandler) GetJobPostedFeed(ctx context.Context, req *connect.Request[feedv1.GetJobPostedFeedRequest]) (*connect.Response[feedv1.GetJobPostedFeedResponse], error) {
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
	videos, total, err := h.feedService.GetJobPostedFeed(ctx, creatorID, requestingUserID, page, pageSize, statusFilter)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&feedv1.GetJobPostedFeedResponse{
		Videos:     feedVideosToProto(videos),
		Pagination: createPaginationResponse(page, pageSize, total),
	}), nil
}

// GetJobDoneFeed returns videos for jobs completed by user_id as worker (Jobs Done tab).
func (h *FeedHandler) GetJobDoneFeed(ctx context.Context, req *connect.Request[feedv1.GetJobDoneFeedRequest]) (*connect.Response[feedv1.GetJobDoneFeedResponse], error) {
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
	videos, total, err := h.feedService.GetJobDoneFeed(ctx, userID, requestingUserID, page, pageSize, statusFilter)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&feedv1.GetJobDoneFeedResponse{
		Videos:     feedVideosToProto(videos),
		Pagination: createPaginationResponse(page, pageSize, total),
	}), nil
}

// GetVideosByHashtag returns videos with the given hashtag (FeedVideo with engagement + interaction state).
func (h *FeedHandler) GetVideosByHashtag(ctx context.Context, req *connect.Request[feedv1.GetVideosByHashtagRequest]) (*connect.Response[feedv1.GetVideosByHashtagResponse], error) {
	userID, _ := middleware.GetUserID(ctx)
	page, pageSize := extractPagination(req.Msg.Pagination)
	hashtag := req.Msg.Hashtag
	if hashtag == "" {
		return nil, errutil.ToConnectError(errutil.ErrInvalidInput)
	}
	offset := (page - 1) * pageSize
	videos, total, err := h.feedService.GetVideosByHashtag(ctx, userID, hashtag, pageSize, offset)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&feedv1.GetVideosByHashtagResponse{
		Videos:     feedVideosToProto(videos),
		TotalCount: total,
		Pagination: createPaginationResponse(page, pageSize, total),
	}), nil
}

// GetVideosByLocation returns videos near the given location.
func (h *FeedHandler) GetVideosByLocation(ctx context.Context, req *connect.Request[feedv1.GetVideosByLocationRequest]) (*connect.Response[feedv1.GetVideosByLocationResponse], error) {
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
	videos, total, err := h.feedService.GetVideosByLocation(ctx, userID, req.Msg.Latitude, req.Msg.Longitude, radiusKm, pageSize, offset)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&feedv1.GetVideosByLocationResponse{
		Videos:     feedVideosToProto(videos),
		TotalCount: total,
		Pagination: createPaginationResponse(page, pageSize, total),
	}), nil
}

// SearchVideos returns videos matching the query.
func (h *FeedHandler) SearchVideos(ctx context.Context, req *connect.Request[feedv1.SearchVideosRequest]) (*connect.Response[feedv1.SearchVideosResponse], error) {
	userID, _ := middleware.GetUserID(ctx)
	if strings.TrimSpace(req.Msg.Query) == "" {
		return nil, errutil.ToConnectError(errutil.ErrInvalidInput)
	}
	page, pageSize := extractPagination(req.Msg.Pagination)
	offset := (page - 1) * pageSize
	videos, total, err := h.feedService.SearchVideos(ctx, userID, req.Msg.Query, pageSize, offset)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&feedv1.SearchVideosResponse{
		Videos:     feedVideosToProto(videos),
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
	hashtags, err := h.feedService.SearchHashtags(ctx, req.Msg.Query, limit)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	out := make([]*feedv1.HashtagSummary, 0, len(hashtags))
	for _, ht := range hashtags {
		if ht == nil {
			continue
		}
		out = append(out, &feedv1.HashtagSummary{
			Id:       ht.Id,
			Name:     ht.Name,
			UseCount: ht.UseCount,
		})
	}
	return connect.NewResponse(&feedv1.SearchHashtagsResponse{Hashtags: out}), nil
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

// SetContentPreferences sets user's content preferences
func (h *FeedHandler) SetContentPreferences(ctx context.Context, req *connect.Request[feedv1.SetContentPreferencesRequest]) (*connect.Response[feedv1.SetContentPreferencesResponse], error) {
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("SetContentPreferences is not implemented"))
}

// GetContentPreferences returns user's content preferences
func (h *FeedHandler) GetContentPreferences(ctx context.Context, req *connect.Request[feedv1.GetContentPreferencesRequest]) (*connect.Response[feedv1.GetContentPreferencesResponse], error) {
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("GetContentPreferences is not implemented"))
}

// MarkVideoSeen marks a video as seen
func (h *FeedHandler) MarkVideoSeen(ctx context.Context, req *connect.Request[feedv1.MarkVideoSeenRequest]) (*connect.Response[feedv1.MarkVideoSeenResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	videoID, err := uuid.Parse(req.Msg.VideoId)
	if err != nil {
		return nil, errutil.ToConnectError(errutil.ErrInvalidInput)
	}
	if req.Msg.WatchTimeMs < 0 || req.Msg.WatchPercentage < 0 || req.Msg.WatchPercentage > 1 {
		return nil, errutil.ToConnectError(errutil.ErrInvalidInput)
	}

	if err := h.feedService.MarkVideoSeen(ctx, userID, videoID, int(req.Msg.WatchTimeMs), float64(req.Msg.WatchPercentage)); err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&feedv1.MarkVideoSeenResponse{Success: true}), nil
}

// BatchMarkVideosSeen marks multiple videos as seen
func (h *FeedHandler) BatchMarkVideosSeen(ctx context.Context, req *connect.Request[feedv1.BatchMarkVideosSeenRequest]) (*connect.Response[feedv1.BatchMarkVideosSeenResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	videos := make([]models.SeenVideo, 0, len(req.Msg.Videos))
	for _, v := range req.Msg.Videos {
		videoID, err := uuid.Parse(v.VideoId)
		if err != nil {
			return nil, errutil.ToConnectError(errutil.ErrInvalidInput)
		}
		if v.WatchTimeMs < 0 || v.WatchPercentage < 0 || v.WatchPercentage > 1 {
			return nil, errutil.ToConnectError(errutil.ErrInvalidInput)
		}
		videos = append(videos, models.SeenVideo{
			UserID:          userID,
			VideoID:         videoID,
			WatchTimeMs:     int(v.WatchTimeMs),
			WatchPercentage: float64(v.WatchPercentage),
		})
	}

	count, err := h.feedService.BatchMarkVideosSeen(ctx, videos)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&feedv1.BatchMarkVideosSeenResponse{
		MarkedCount: int32(count),
	}), nil
}

// HideVideo hides a video from feeds
func (h *FeedHandler) HideVideo(ctx context.Context, req *connect.Request[feedv1.HideVideoRequest]) (*connect.Response[feedv1.HideVideoResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	if _, err := uuid.Parse(req.Msg.VideoId); err != nil {
		return nil, errutil.ToConnectError(errutil.ErrInvalidInput)
	}
	if err := h.feedService.HideVideo(ctx, userID, req.Msg.VideoId, req.Msg.Reason); err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&feedv1.HideVideoResponse{Success: true}), nil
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

func feedVideosToProto(videos []models.FeedVideo) []*feedv1.FeedVideo {
	result := make([]*feedv1.FeedVideo, len(videos))
	for i, v := range videos {
		result[i] = &feedv1.FeedVideo{
			VideoId:            v.VideoID.String(),
			CreatorId:          v.CreatorID.String(),
			Location:           locationToProto(v.Location),
			DistanceKm:         v.DistanceKm,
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
				Id:          v.Creator.ID.String(),
				Username:    v.Creator.Username,
				DisplayName: v.Creator.DisplayName,
				AvatarUrl:   v.Creator.AvatarURL,
				IsVerified:  v.Creator.IsVerified,
			}
		}
		// Flattened playback fields (FeedVideo schema v0.0.60)
		if v.VideoSummary != nil {
			if v.VideoSummary.HlsUrl != "" {
				result[i].HlsUrl = &v.VideoSummary.HlsUrl
			}
			if v.VideoSummary.ThumbnailUrl != "" {
				result[i].ThumbnailUrl = &v.VideoSummary.ThumbnailUrl
			}
			if v.VideoSummary.Caption != "" {
				result[i].Caption = &v.VideoSummary.Caption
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
		if v.VideoStatus != "" {
			result[i].VideoStatus = &v.VideoStatus
		}
		result[i].IsJob = &v.IsJob
		if v.JobSummary != nil {
			result[i].Job = jobSummaryToProto(v.JobSummary)
		}
	}
	return result
}

func jobSummaryToProto(j *models.JobSummary) *feedv1.JobSummary {
	if j == nil {
		return nil
	}
	return &feedv1.JobSummary{
		JobId:          j.JobID,
		Title:          j.Title,
		Tags:           j.Tags,
		EstimatedPrice: j.EstimatedPrice,
		AcceptedPrice:  j.AcceptedPrice,
		Currency:       j.Currency,
		JobStatus:      j.JobStatus,
		BidCount:       j.BidCount,
		JobType:        j.JobType,
		LocationName:   j.LocationName,
		Deadline:       j.Deadline,
		Urgency:        j.Urgency,
		HasBid:         j.HasBid,
		MyBidId:        j.MyBidID,
		CanBid:         j.CanBid,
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
