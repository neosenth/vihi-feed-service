package handler

import (
	"context"

	"connectrpc.com/connect"
	feedv1 "git.xsenth.com/neosenth/vihi-gen-go/feed/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/feed/v1/feedv1connect"
	"github.com/google/uuid"

	"git.xsenth.com/neosenth/vihi-feed-service/internal/service"
	"git.xsenth.com/neosenth/vihi-feed-service/pkg/errutil"
)

// InternalFeedServiceHandler implements the InternalFeedService handlers
type InternalFeedServiceHandler struct {
	feedService *service.FeedService
}

// NewInternalFeedServiceHandler creates a new internal feed handler
func NewInternalFeedServiceHandler(feedService *service.FeedService) *InternalFeedServiceHandler {
	return &InternalFeedServiceHandler{feedService: feedService}
}

// Ensure InternalFeedServiceHandler implements the interface
var _ feedv1connect.InternalFeedServiceHandler = (*InternalFeedServiceHandler)(nil)

// GetFeedStats returns feed engagement stats
func (h *InternalFeedServiceHandler) GetFeedStats(ctx context.Context, req *connect.Request[feedv1.GetFeedStatsRequest]) (*connect.Response[feedv1.GetFeedStatsResponse], error) {
	// TODO: Implement for admin/debugging - currently placeholder as in original code
	return connect.NewResponse(&feedv1.GetFeedStatsResponse{}), nil
}

// GetSharePreview returns aggregated share-preview data for a video (for share-link-service).
func (h *InternalFeedServiceHandler) GetSharePreview(ctx context.Context, req *connect.Request[feedv1.GetSharePreviewRequest]) (*connect.Response[feedv1.GetSharePreviewResponse], error) {
	videoID, err := uuid.Parse(req.Msg.VideoId)
	if err != nil {
		return nil, errutil.ToConnectError(errutil.ErrInvalidInput)
	}
	out, err := h.feedService.GetSharePreview(ctx, videoID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&feedv1.GetSharePreviewResponse{
		ThumbnailUrl:      out.ThumbnailURL,
		Caption:           out.Caption,
		CreatorName:       out.CreatorName,
		CreatorAvatarUrl:  out.CreatorAvatarURL,
		AppDeepLink:       out.AppDeepLink,
		LikeCount:         out.LikeCount,
		CommentCount:      out.CommentCount,
		ShareCount:        out.ShareCount,
	}), nil
}
