package jobclient

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"connectrpc.com/connect"
	commonv1 "git.xsenth.com/neosenth/vihi-gen-go/common/v1"
	jobv1 "git.xsenth.com/neosenth/vihi-gen-go/job/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/job/v1/jobv1connect"
	"github.com/google/uuid"
)

const serviceNameHeader = "X-Service-Name"
const serviceName = "feed-service"

// Client calls InternalJobService for job summary enrichment.
type Client struct {
	client  jobv1connect.InternalJobServiceClient
	timeout time.Duration
}

// NewClient creates a client for InternalJobService at baseURL.
func NewClient(baseURL string, timeout time.Duration) *Client {
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	httpClient := &http.Client{Timeout: timeout}
	client := jobv1connect.NewInternalJobServiceClient(httpClient, baseURL, connect.WithGRPC())
	return &Client{client: client, timeout: timeout}
}

// BatchGetJobsByContentIds returns jobs keyed by content_id for the given content IDs.
// Only content items that have an associated job are included in the map.
func (c *Client) BatchGetJobsByContentIds(ctx context.Context, contentIDs []string) (map[string]*jobv1.Job, error) {
	if len(contentIDs) == 0 {
		return nil, nil
	}
	req := connect.NewRequest(&jobv1.BatchGetJobsByContentIdsRequest{ContentIds: contentIDs})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.BatchGetJobsByContentIds(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("InternalJobService BatchGetJobsByContentIds: %w", err)
	}
	if resp.Msg == nil || resp.Msg.Jobs == nil {
		return nil, nil
	}
	return resp.Msg.Jobs, nil
}

// BatchGetBidStatesByBidder returns bid state keyed by job_id for a bidder.
func (c *Client) BatchGetBidStatesByBidder(ctx context.Context, jobIDs []string, bidderID string) (map[string]*jobv1.BidStateByJob, error) {
	if len(jobIDs) == 0 || bidderID == "" {
		return map[string]*jobv1.BidStateByJob{}, nil
	}
	req := connect.NewRequest(&jobv1.BatchGetBidStatesByBidderRequest{
		JobIds:   jobIDs,
		BidderId: bidderID,
	})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.BatchGetBidStatesByBidder(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("InternalJobService BatchGetBidStatesByBidder: %w", err)
	}
	if resp.Msg == nil || resp.Msg.BidStates == nil {
		return map[string]*jobv1.BidStateByJob{}, nil
	}
	return resp.Msg.BidStates, nil
}

// ListMyPostedJobs returns jobs posted by the user (internal). For GetJobPostedFeed.
func (c *Client) ListMyPostedJobs(ctx context.Context, userID uuid.UUID, statusFilter string, page, pageSize int) ([]*jobv1.Job, int64, error) {
	req := &jobv1.ListMyPostedJobsInternalRequest{
		UserId: userID.String(),
		Pagination: &commonv1.PaginationRequest{
			Page:     int32(page),
			PageSize: int32(pageSize),
		},
	}
	if statusFilter != "" {
		req.StatusFilter = jobStatusFromString(statusFilter)
	}
	connectReq := connect.NewRequest(req)
	connectReq.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.ListMyPostedJobs(ctx, connectReq)
	if err != nil {
		return nil, 0, fmt.Errorf("InternalJobService ListMyPostedJobs: %w", err)
	}
	if resp.Msg == nil {
		return nil, 0, nil
	}
	total := int64(0)
	if resp.Msg.Pagination != nil {
		total = resp.Msg.Pagination.TotalItems
	}
	return resp.Msg.Jobs, total, nil
}

// ListMyOrders returns orders for the user (internal). For GetJobDoneFeed.
func (c *Client) ListMyOrders(ctx context.Context, userID uuid.UUID, statusFilter string, page, pageSize int) ([]*jobv1.JobOrder, int64, error) {
	req := &jobv1.ListMyOrdersInternalRequest{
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
		return nil, 0, fmt.Errorf("InternalJobService ListMyOrders: %w", err)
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

// BatchGetJobsByJobIds returns jobs keyed by job_id (internal). For GetJobDoneFeed.
func (c *Client) BatchGetJobsByJobIds(ctx context.Context, jobIDs []string) (map[string]*jobv1.Job, error) {
	if len(jobIDs) == 0 {
		return nil, nil
	}
	req := connect.NewRequest(&jobv1.BatchGetJobsByJobIdsRequest{JobIds: jobIDs})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.BatchGetJobsByJobIds(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("InternalJobService BatchGetJobsByJobIds: %w", err)
	}
	if resp.Msg == nil || resp.Msg.Jobs == nil {
		return nil, nil
	}
	return resp.Msg.Jobs, nil
}

func jobStatusFromString(s string) *jobv1.JobStatus {
	status := jobv1.JobStatus_JOB_STATUS_UNSPECIFIED
	switch s {
	case "open", "JOB_STATUS_OPEN":
		status = jobv1.JobStatus_JOB_STATUS_OPEN
	case "hired", "JOB_STATUS_HIRED":
		status = jobv1.JobStatus_JOB_STATUS_HIRED
	case "completed", "JOB_STATUS_COMPLETED":
		status = jobv1.JobStatus_JOB_STATUS_COMPLETED
	case "cancelled", "JOB_STATUS_CANCELLED":
		status = jobv1.JobStatus_JOB_STATUS_CANCELLED
	case "expired", "JOB_STATUS_EXPIRED":
		status = jobv1.JobStatus_JOB_STATUS_EXPIRED
	}
	return &status
}

func orderStatusFromString(s string) *jobv1.OrderStatus {
	status := jobv1.OrderStatus_ORDER_STATUS_UNSPECIFIED
	switch s {
	case "active", "ORDER_STATUS_ACTIVE":
		status = jobv1.OrderStatus_ORDER_STATUS_ACTIVE
	case "completed", "ORDER_STATUS_COMPLETED":
		status = jobv1.OrderStatus_ORDER_STATUS_COMPLETED
	case "cancelled_by_poster", "ORDER_STATUS_CANCELLED_BY_POSTER":
		status = jobv1.OrderStatus_ORDER_STATUS_CANCELLED_BY_POSTER
	case "cancelled_by_worker", "ORDER_STATUS_CANCELLED_BY_WORKER":
		status = jobv1.OrderStatus_ORDER_STATUS_CANCELLED_BY_WORKER
	}
	return &status
}
