package contentclient

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"connectrpc.com/connect"
	commonv1 "git.xsenth.com/neosenth/vihi-gen-go/common/v1"
	contentv1 "git.xsenth.com/neosenth/vihi-gen-go/content/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/content/v1/contentv1connect"
)

const serviceNameHeader = "X-Service-Name"
const serviceName = "feed-service"

type Client struct {
	client  contentv1connect.InternalContentServiceClient
	timeout time.Duration
}

func NewClient(baseURL string, timeout time.Duration) *Client {
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	httpClient := &http.Client{Timeout: timeout}
	client := contentv1connect.NewInternalContentServiceClient(httpClient, baseURL, connect.WithGRPC())
	return &Client{client: client, timeout: timeout}
}

func (c *Client) BatchGetContentsByIDs(ctx context.Context, contentIDs []string) (map[string]*contentv1.Content, error) {
	if len(contentIDs) == 0 {
		return map[string]*contentv1.Content{}, nil
	}
	req := connect.NewRequest(&contentv1.BatchGetContentsByIdsRequest{ContentIds: contentIDs})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.BatchGetContentsByIds(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("InternalContentService BatchGetContentsByIds: %w", err)
	}
	out := make(map[string]*contentv1.Content, len(resp.Msg.GetItems()))
	for _, item := range resp.Msg.GetItems() {
		if item != nil && item.GetContentId() != "" {
			out[item.GetContentId()] = item
		}
	}
	return out, nil
}

func (c *Client) BatchGetContentsByHeroMediaAssetIDs(ctx context.Context, mediaAssetIDs []string) (map[string]*contentv1.Content, error) {
	if len(mediaAssetIDs) == 0 {
		return map[string]*contentv1.Content{}, nil
	}
	req := connect.NewRequest(&contentv1.BatchGetContentsByHeroMediaAssetIdsRequest{MediaAssetIds: mediaAssetIDs})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.BatchGetContentsByHeroMediaAssetIds(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("InternalContentService BatchGetContentsByHeroMediaAssetIds: %w", err)
	}
	out := make(map[string]*contentv1.Content, len(resp.Msg.GetItems()))
	for _, item := range resp.Msg.GetItems() {
		if item == nil || item.GetHeroMedia() == nil || item.GetHeroMedia().GetMediaAssetId() == "" {
			continue
		}
		out[item.GetHeroMedia().GetMediaAssetId()] = item
	}
	return out, nil
}

func (c *Client) ListCreatorContentInternal(ctx context.Context, creatorID, requestingUserID string, limit, offset int, contentType *contentv1.ContentType) ([]*contentv1.Content, int64, error) {
	page := int32(1)
	if limit > 0 {
		page = int32(offset/limit + 1)
	}
	reqMsg := &contentv1.ListCreatorContentInternalRequest{
		CreatorId: creatorID,
		Pagination: &commonv1.PaginationRequest{
			Page:     page,
			PageSize: int32(limit),
		},
	}
	if requestingUserID != "" {
		reqMsg.RequestingUserId = &requestingUserID
	}
	if contentType != nil {
		reqMsg.ContentTypeFilter = contentType
	}
	req := connect.NewRequest(reqMsg)
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.ListCreatorContentInternal(ctx, req)
	if err != nil {
		return nil, 0, fmt.Errorf("InternalContentService ListCreatorContentInternal: %w", err)
	}
	total := resp.Msg.GetPagination().GetTotalItems()
	if total == 0 {
		total = int64(len(resp.Msg.GetItems()))
	}
	return resp.Msg.GetItems(), total, nil
}

func (c *Client) SearchContents(ctx context.Context, query string, limit, offset int) ([]*contentv1.Content, int64, error) {
	page := int32(1)
	if limit > 0 {
		page = int32(offset/limit + 1)
	}
	req := connect.NewRequest(&contentv1.SearchContentsRequest{
		Query: query,
		Pagination: &commonv1.PaginationRequest{
			Page:     page,
			PageSize: int32(limit),
		},
	})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.SearchContents(ctx, req)
	if err != nil {
		return nil, 0, fmt.Errorf("InternalContentService SearchContents: %w", err)
	}
	total := resp.Msg.GetPagination().GetTotalItems()
	if total == 0 {
		total = int64(len(resp.Msg.GetItems()))
	}
	return resp.Msg.GetItems(), total, nil
}

func (c *Client) GetContentsByHashtag(ctx context.Context, hashtag string, limit, offset int) ([]*contentv1.Content, int64, error) {
	page := int32(1)
	if limit > 0 {
		page = int32(offset/limit + 1)
	}
	req := connect.NewRequest(&contentv1.GetContentsByHashtagRequest{
		Hashtag: hashtag,
		Pagination: &commonv1.PaginationRequest{
			Page:     page,
			PageSize: int32(limit),
		},
	})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.GetContentsByHashtag(ctx, req)
	if err != nil {
		return nil, 0, fmt.Errorf("InternalContentService GetContentsByHashtag: %w", err)
	}
	total := resp.Msg.GetPagination().GetTotalItems()
	if total == 0 {
		total = int64(len(resp.Msg.GetItems()))
	}
	return resp.Msg.GetItems(), total, nil
}

// ListRecentTakes returns recent shoppable pro Takes for the Home "Watch pros
// at work" rail.
func (c *Client) ListRecentTakes(ctx context.Context, limit, offset int) ([]*contentv1.Content, error) {
	req := connect.NewRequest(&contentv1.ListRecentTakesRequest{
		Limit:  int32(limit),
		Offset: int32(offset),
	})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.ListRecentTakes(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("InternalContentService ListRecentTakes: %w", err)
	}
	return resp.Msg.GetItems(), nil
}

func (c *Client) GetContentsByLocation(ctx context.Context, lat, lng, radiusKm float64, limit, offset int) ([]*contentv1.Content, int64, error) {
	page := int32(1)
	if limit > 0 {
		page = int32(offset/limit + 1)
	}
	req := connect.NewRequest(&contentv1.GetContentsByLocationRequest{
		Latitude:  lat,
		Longitude: lng,
		RadiusKm:  radiusKm,
		Pagination: &commonv1.PaginationRequest{
			Page:     page,
			PageSize: int32(limit),
		},
	})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.GetContentsByLocation(ctx, req)
	if err != nil {
		return nil, 0, fmt.Errorf("InternalContentService GetContentsByLocation: %w", err)
	}
	total := resp.Msg.GetPagination().GetTotalItems()
	if total == 0 {
		total = int64(len(resp.Msg.GetItems()))
	}
	return resp.Msg.GetItems(), total, nil
}

func (c *Client) SearchHashtags(ctx context.Context, query string, limit int32) ([]*contentv1.HashtagSummary, int64, error) {
	req := connect.NewRequest(&contentv1.SearchHashtagsRequest{
		Query: query,
		Limit: limit,
	})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.SearchHashtags(ctx, req)
	if err != nil {
		return nil, 0, fmt.Errorf("InternalContentService SearchHashtags: %w", err)
	}
	total := resp.Msg.GetTotalCount()
	if total == 0 {
		total = int64(len(resp.Msg.GetHashtags()))
	}
	return resp.Msg.GetHashtags(), total, nil
}
