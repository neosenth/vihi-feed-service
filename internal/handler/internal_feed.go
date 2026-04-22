package handler

import (
	"context"

	"connectrpc.com/connect"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/models"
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

// GetFeedItemByContentId returns one canonical FeedItem payload by content_id for internal consumers.
func (h *InternalFeedServiceHandler) GetFeedItemByContentId(ctx context.Context, req *connect.Request[feedv1.GetFeedItemByContentIdRequest]) (*connect.Response[feedv1.GetFeedItemByContentIdResponse], error) {
	contentID := req.Msg.GetContentId()
	if contentID == "" {
		return nil, errutil.ToConnectError(errutil.ErrInvalidInput)
	}
	var requester *uuid.UUID
	if req.Msg.RequestingUserId != nil && *req.Msg.RequestingUserId != "" {
		parsed, parseErr := uuid.Parse(*req.Msg.RequestingUserId)
		if parseErr != nil {
			return nil, errutil.ToConnectError(errutil.ErrInvalidInput)
		}
		requester = &parsed
	}
	item, err := h.feedService.GetFeedContentByContentID(ctx, contentID, requester)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	items := feedItemsToProto([]models.FeedContent{*item})
	if len(items) == 0 {
		return nil, errutil.ToConnectError(errutil.ErrNotFound)
	}
	return connect.NewResponse(&feedv1.GetFeedItemByContentIdResponse{Item: items[0]}), nil
}

// GetSharePreview returns aggregated share-preview data for a content item (for share-link-service).
func (h *InternalFeedServiceHandler) GetSharePreview(ctx context.Context, req *connect.Request[feedv1.GetSharePreviewRequest]) (*connect.Response[feedv1.GetSharePreviewResponse], error) {
	contentID := req.Msg.GetContentId()
	if contentID == "" {
		return nil, errutil.ToConnectError(errutil.ErrInvalidInput)
	}
	out, err := h.feedService.GetSharePreview(ctx, contentID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&feedv1.GetSharePreviewResponse{
		ThumbnailUrl:     out.ThumbnailURL,
		Body:             localizedText(out.Body, out.BodyLocale),
		CreatorName:      out.CreatorName,
		CreatorAvatarUrl: out.CreatorAvatarURL,
		AppDeepLink:      out.AppDeepLink,
		LikeCount:        out.LikeCount,
		CommentCount:     out.CommentCount,
		ShareCount:       out.ShareCount,
		Gig:              gigSummaryToProto(out.Gig),
	}), nil
}

// GetNotificationRecipientsForContent returns hard-policy-filtered recipients for a newly published content item.
func (h *InternalFeedServiceHandler) GetNotificationRecipientsForContent(
	ctx context.Context,
	req *connect.Request[feedv1.GetNotificationRecipientsForContentRequest],
) (*connect.Response[feedv1.GetNotificationRecipientsForContentResponse], error) {
	contentID := req.Msg.GetContentId()
	if contentID == "" {
		return nil, errutil.ToConnectError(errutil.ErrInvalidInput)
	}
	out, err := h.feedService.GetNotificationRecipientsForContent(
		ctx,
		contentID,
		int(req.Msg.GetFollowingLimit()),
		int(req.Msg.GetInterestLimit()),
		int(req.Msg.GetTotalLimit()),
	)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&feedv1.GetNotificationRecipientsForContentResponse{
		Recipients:           out.Recipients,
		ModelVersion:         out.ModelVersion,
		UsedFallbackFeatures: out.UsedFallbackFeatures,
	}), nil
}
