package gigclient

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"connectrpc.com/connect"
	commonv1 "git.xsenth.com/neosenth/vihi-gen-go/common/v1"
	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/gig/v1/gigv1connect"
	"github.com/google/uuid"
)

const serviceNameHeader = "X-Service-Name"
const serviceName = "feed-service"

// Client calls InternalGigService for gig summary enrichment.
type Client struct {
	client  gigv1connect.InternalGigServiceClient
	timeout time.Duration
}

// NewClient creates a client for InternalGigService at baseURL.
func NewClient(baseURL string, timeout time.Duration) *Client {
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	httpClient := &http.Client{Timeout: timeout}
	client := gigv1connect.NewInternalGigServiceClient(httpClient, baseURL, connect.WithGRPC())
	return &Client{client: client, timeout: timeout}
}

// BatchGetGigsByContentIds returns gigs keyed by content_id for the given content IDs.
// Only content items that have an associated gig are included in the map.
func (c *Client) BatchGetGigsByContentIds(ctx context.Context, contentIDs []string) (map[string]*gigv1.Gig, error) {
	if len(contentIDs) == 0 {
		return nil, nil
	}
	req := connect.NewRequest(&gigv1.BatchGetGigsByContentIdsRequest{ContentIds: contentIDs})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.BatchGetGigsByContentIds(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("InternalGigService BatchGetGigsByContentIds: %w", err)
	}
	if resp.Msg == nil || resp.Msg.Gigs == nil {
		return nil, nil
	}
	return resp.Msg.Gigs, nil
}

func (c *Client) ListPriorityGigCandidates(ctx context.Context, viewerLat, viewerLng, radiusKm float64, limit int32) ([]*gigv1.Gig, error) {
	req := connect.NewRequest(&gigv1.ListPriorityGigCandidatesRequest{
		ViewerLat: viewerLat,
		ViewerLng: viewerLng,
		RadiusKm:  radiusKm,
		Limit:     limit,
	})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.ListPriorityGigCandidates(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("InternalGigService ListPriorityGigCandidates: %w", err)
	}
	if resp.Msg == nil {
		return nil, nil
	}
	return resp.Msg.Gigs, nil
}

// BatchGetQuoteStatesByQuoter returns quote state keyed by gig_id for a quoter.
func (c *Client) BatchGetQuoteStatesByQuoter(ctx context.Context, gigIDs []string, quoterID string) (map[string]*gigv1.QuoteStateByGig, error) {
	if len(gigIDs) == 0 || quoterID == "" {
		return map[string]*gigv1.QuoteStateByGig{}, nil
	}
	req := connect.NewRequest(&gigv1.BatchGetQuoteStatesByQuoterRequest{
		GigIds:   gigIDs,
		QuoterId: quoterID,
	})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.BatchGetQuoteStatesByQuoter(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("InternalGigService BatchGetQuoteStatesByQuoter: %w", err)
	}
	if resp.Msg == nil || resp.Msg.QuoteStates == nil {
		return map[string]*gigv1.QuoteStateByGig{}, nil
	}
	return resp.Msg.QuoteStates, nil
}

// ListMyPostedGigs returns gigs posted by the user (internal). For GetGigPostedFeed.
func (c *Client) ListMyPostedGigs(ctx context.Context, userID uuid.UUID, statusFilter string, page, pageSize int) ([]*gigv1.Gig, int64, error) {
	req := &gigv1.ListMyPostedGigsInternalRequest{
		UserId: userID.String(),
		Pagination: &commonv1.PaginationRequest{
			Page:     int32(page),
			PageSize: int32(pageSize),
		},
	}
	if statusFilter != "" {
		req.StatusFilter = gigStatusFromString(statusFilter)
	}
	connectReq := connect.NewRequest(req)
	connectReq.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.ListMyPostedGigs(ctx, connectReq)
	if err != nil {
		return nil, 0, fmt.Errorf("InternalGigService ListMyPostedGigs: %w", err)
	}
	if resp.Msg == nil {
		return nil, 0, nil
	}
	total := int64(0)
	if resp.Msg.Pagination != nil {
		total = resp.Msg.Pagination.TotalItems
	}
	return resp.Msg.Gigs, total, nil
}

// ListCompletedGigsAsPro returns gigs completed by the user as the hired pro (internal). For GetGigDoneFeed.
func (c *Client) ListCompletedGigsAsPro(ctx context.Context, userID uuid.UUID, page, pageSize int) ([]*gigv1.Gig, int64, error) {
	req := &gigv1.ListCompletedGigsAsProRequest{
		UserId: userID.String(),
		Pagination: &commonv1.PaginationRequest{
			Page:     int32(page),
			PageSize: int32(pageSize),
		},
	}
	connectReq := connect.NewRequest(req)
	connectReq.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.ListCompletedGigsAsPro(ctx, connectReq)
	if err != nil {
		return nil, 0, fmt.Errorf("InternalGigService ListCompletedGigsAsPro: %w", err)
	}
	if resp.Msg == nil {
		return nil, 0, nil
	}
	total := int64(0)
	if resp.Msg.Pagination != nil {
		total = resp.Msg.Pagination.TotalItems
	}
	return resp.Msg.Gigs, total, nil
}

// ListMyOrders returns orders for the user (internal). For GetGigDoneFeed.
func (c *Client) ListMyOrders(ctx context.Context, userID uuid.UUID, statusFilter string, page, pageSize int) ([]*gigv1.GigOrder, int64, error) {
	req := &gigv1.ListMyOrdersInternalRequest{
		UserId: userID.String(),
		Pagination: &commonv1.PaginationRequest{
			Page:     int32(page),
			PageSize: int32(pageSize),
		},
	}
	if statusFilter != "" {
		req.StatusFilter = orderStatusFromString(statusFilter)
	}
	connectReq := connect.NewRequest(req)
	connectReq.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.ListMyOrders(ctx, connectReq)
	if err != nil {
		return nil, 0, fmt.Errorf("InternalGigService ListMyOrders: %w", err)
	}
	if resp.Msg == nil {
		return nil, 0, nil
	}
	total := int64(0)
	if resp.Msg.Pagination != nil {
		total = resp.Msg.Pagination.TotalItems
	}
	return resp.Msg.Orders, total, nil
}

// BatchGetGigsByGigIds returns gigs keyed by gig_id (internal). For GetGigDoneFeed.
func (c *Client) BatchGetGigsByGigIds(ctx context.Context, gigIDs []string) (map[string]*gigv1.Gig, error) {
	if len(gigIDs) == 0 {
		return nil, nil
	}
	req := connect.NewRequest(&gigv1.BatchGetGigsByGigIdsRequest{GigIds: gigIDs})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.BatchGetGigsByGigIds(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("InternalGigService BatchGetGigsByGigIds: %w", err)
	}
	if resp.Msg == nil || resp.Msg.Gigs == nil {
		return nil, nil
	}
	return resp.Msg.Gigs, nil
}

func gigStatusFromString(s string) *gigv1.GigStatus {
	status := gigv1.GigStatus_GIG_STATUS_UNSPECIFIED
	switch s {
	case "open", "GIG_STATUS_OPEN":
		status = gigv1.GigStatus_GIG_STATUS_OPEN
	case "hired", "GIG_STATUS_HIRED":
		status = gigv1.GigStatus_GIG_STATUS_HIRED
	case "completed", "GIG_STATUS_COMPLETED":
		status = gigv1.GigStatus_GIG_STATUS_COMPLETED
	case "cancelled", "GIG_STATUS_CANCELLED":
		status = gigv1.GigStatus_GIG_STATUS_CANCELLED
	case "expired", "GIG_STATUS_EXPIRED":
		status = gigv1.GigStatus_GIG_STATUS_EXPIRED
	}
	return &status
}

func orderStatusFromString(s string) *gigv1.OrderStatus {
	status := gigv1.OrderStatus_ORDER_STATUS_UNSPECIFIED
	switch s {
	case "active", "ORDER_STATUS_ACTIVE":
		status = gigv1.OrderStatus_ORDER_STATUS_ACTIVE
	case "completed", "ORDER_STATUS_COMPLETED":
		status = gigv1.OrderStatus_ORDER_STATUS_COMPLETED
	case "cancelled_by_client", "ORDER_STATUS_CANCELLED_BY_CLIENT":
		status = gigv1.OrderStatus_ORDER_STATUS_CANCELLED_BY_CLIENT
	case "cancelled_by_pro", "ORDER_STATUS_CANCELLED_BY_PRO":
		status = gigv1.OrderStatus_ORDER_STATUS_CANCELLED_BY_PRO
	}
	return &status
}
