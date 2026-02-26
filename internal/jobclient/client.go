package jobclient

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"connectrpc.com/connect"
	jobv1 "git.xsenth.com/neosenth/vihi-gen-go/job/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/job/v1/jobv1connect"
)

const serviceNameHeader = "X-Service-Name"
const serviceName = "feed-service"

// Client calls InternalJobService for job summary enrichment (BatchGetJobsByVideoIds).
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

// BatchGetJobsByVideoIds returns jobs keyed by video_id for the given video IDs.
// Only videos that have an associated job are included in the map.
func (c *Client) BatchGetJobsByVideoIds(ctx context.Context, videoIDs []string) (map[string]*jobv1.Job, error) {
	if len(videoIDs) == 0 {
		return nil, nil
	}
	req := connect.NewRequest(&jobv1.BatchGetJobsByVideoIdsRequest{VideoIds: videoIDs})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.BatchGetJobsByVideoIds(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("InternalJobService BatchGetJobsByVideoIds: %w", err)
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
