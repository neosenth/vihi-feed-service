package handler

import (
	"context"

	"connectrpc.com/connect"
	feedv1 "git.xsenth.com/neosenth/vihi-gen-go/feed/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/feed/v1/feedv1connect"

	"git.xsenth.com/neosenth/vihi-feed-service/internal/service"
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
