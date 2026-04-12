package searchclient

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"connectrpc.com/connect"

	"git.xsenth.com/neosenth/vihi-feed-service/internal/models"
	searchv1 "git.xsenth.com/neosenth/vihi-gen-go/search/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/search/v1/searchv1connect"
)

const serviceNameHeader = "X-Service-Name"
const serviceName = "feed-service"

// Client calls SearchService for discover metadata.
type Client struct {
	client  searchv1connect.SearchServiceClient
	timeout time.Duration
}

type PopularSearchesResult struct {
	Searches []models.SearchQuerySummary
	Total    int64
}

// NewClient creates a client for SearchService at baseURL.
func NewClient(baseURL string, timeout time.Duration) *Client {
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	httpClient := &http.Client{Timeout: timeout}
	client := searchv1connect.NewSearchServiceClient(httpClient, baseURL, connect.WithGRPC())
	return &Client{client: client, timeout: timeout}
}

// GetPopularSearches returns full recorded search terms ordered by popularity.
func (c *Client) GetPopularSearches(ctx context.Context, limit int32) (*PopularSearchesResult, error) {
	if limit <= 0 {
		limit = 10
	}
	req := connect.NewRequest(&searchv1.GetPopularSearchesRequest{Limit: limit})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.GetPopularSearches(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("SearchService GetPopularSearches: %w", err)
	}
	total := int64(0)
	if resp.Msg != nil {
		total = resp.Msg.GetTotal()
	}
	if resp.Msg == nil || len(resp.Msg.Searches) == 0 {
		return &PopularSearchesResult{Searches: []models.SearchQuerySummary{}, Total: total}, nil
	}

	searches := make([]models.SearchQuerySummary, 0, len(resp.Msg.Searches))
	for _, item := range resp.Msg.Searches {
		if item == nil {
			continue
		}
		query := strings.TrimSpace(item.GetQuery())
		if query == "" {
			continue
		}
		searches = append(searches, models.SearchQuerySummary{
			Query:    query,
			UseCount: item.GetUseCount(),
		})
	}
	return &PopularSearchesResult{
		Searches: searches,
		Total:    total,
	}, nil
}
