package videoclient

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"connectrpc.com/connect"

	commonv1 "git.xsenth.com/neosenth/vihi-gen-go/common/v1"
	videov1 "git.xsenth.com/neosenth/vihi-gen-go/video/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/video/v1/videov1connect"
)

const serviceNameHeader = "X-Service-Name"
const serviceName = "feed-service"

// Client calls InternalVideoService for discovery (hashtag, location, search).
type Client struct {
	client  videov1connect.InternalVideoServiceClient
	timeout time.Duration
}

// NewClient creates a client for InternalVideoService at baseURL.
func NewClient(baseURL string, timeout time.Duration) *Client {
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	httpClient := &http.Client{Timeout: timeout}
	client := videov1connect.NewInternalVideoServiceClient(httpClient, baseURL, connect.WithGRPC())
	return &Client{client: client, timeout: timeout}
}

// GetUserVideos returns videos for the given user (creator). Used for GetCreatorFeed.
// When requestingUserID is non-empty and equals userID (owner viewing own profile), the video service returns all visibilities (including processing/draft).
func (c *Client) GetUserVideos(ctx context.Context, userID, requestingUserID string, limit, offset int) ([]*videov1.Video, int64, error) {
	if limit <= 0 {
		limit = 20
	}
	r := &videov1.GetUserVideosRequest{
		UserId: userID,
		Pagination: &commonv1.PaginationRequest{
			Page:     int32(offset/limit + 1),
			PageSize: int32(limit),
		},
	}
	if requestingUserID != "" {
		r.RequestingUserId = &requestingUserID
	}
	req := connect.NewRequest(r)
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.GetUserVideos(ctx, req)
	if err != nil {
		return nil, 0, fmt.Errorf("InternalVideoService GetUserVideos: %w", err)
	}
	total := resp.Msg.Pagination.GetTotalItems()
	if total == 0 {
		total = int64(len(resp.Msg.Videos))
	}
	return resp.Msg.Videos, total, nil
}

// GetVideosByHashtag returns videos with the given hashtag.
func (c *Client) GetVideosByHashtag(ctx context.Context, hashtag string, limit, offset int) ([]*videov1.Video, int64, error) {
	req := connect.NewRequest(&videov1.GetVideosByHashtagRequest{
		Hashtag: hashtag,
		Pagination: &commonv1.PaginationRequest{
			Page:     int32(offset/limit + 1),
			PageSize: int32(limit),
		},
	})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.GetVideosByHashtag(ctx, req)
	if err != nil {
		return nil, 0, fmt.Errorf("InternalVideoService GetVideosByHashtag: %w", err)
	}
	total := resp.Msg.GetTotalVideos()
	if total == 0 {
		total = int64(len(resp.Msg.Videos))
	}
	return resp.Msg.Videos, total, nil
}

// GetVideosByLocation returns videos near the location.
func (c *Client) GetVideosByLocation(ctx context.Context, lat, lng, radiusKm float64, limit, offset int) ([]*videov1.Video, int64, error) {
	req := connect.NewRequest(&videov1.GetVideosByLocationRequest{
		Latitude:  lat,
		Longitude: lng,
		RadiusKm:  radiusKm,
		Pagination: &commonv1.PaginationRequest{
			Page:     int32(offset/limit + 1),
			PageSize: int32(limit),
		},
	})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.GetVideosByLocation(ctx, req)
	if err != nil {
		return nil, 0, fmt.Errorf("InternalVideoService GetVideosByLocation: %w", err)
	}
	total := int64(len(resp.Msg.Videos))
	return resp.Msg.Videos, total, nil
}

// SearchVideos returns videos matching the query.
func (c *Client) SearchVideos(ctx context.Context, query string, limit, offset int) ([]*videov1.Video, int64, error) {
	req := connect.NewRequest(&videov1.SearchVideosRequest{
		Query: query,
		Pagination: &commonv1.PaginationRequest{
			Page:     int32(offset/limit + 1),
			PageSize: int32(limit),
		},
	})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.SearchVideos(ctx, req)
	if err != nil {
		return nil, 0, fmt.Errorf("InternalVideoService SearchVideos: %w", err)
	}
	total := int64(len(resp.Msg.Videos))
	return resp.Msg.Videos, total, nil
}

// SearchHashtags returns hashtags matching the query.
func (c *Client) SearchHashtags(ctx context.Context, query string, limit int32) ([]*videov1.Hashtag, error) {
	req := connect.NewRequest(&videov1.SearchHashtagsRequest{
		Query: query,
		Limit: limit,
	})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.SearchHashtags(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("InternalVideoService SearchHashtags: %w", err)
	}
	return resp.Msg.Hashtags, nil
}

// BatchGetPlaybackURLs returns playback URLs and caption for the given video IDs (for feed enrichment).
// Returns a map video_id -> VideoPlaybackInfo; only ready public videos are included.
func (c *Client) BatchGetPlaybackURLs(ctx context.Context, videoIDs []string) (map[string]*videov1.VideoPlaybackInfo, error) {
	if len(videoIDs) == 0 {
		return nil, nil
	}
	req := connect.NewRequest(&videov1.BatchGetPlaybackURLsRequest{VideoIds: videoIDs})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.BatchGetPlaybackURLs(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("InternalVideoService BatchGetPlaybackURLs: %w", err)
	}
	out := make(map[string]*videov1.VideoPlaybackInfo, len(resp.Msg.Entries))
	for _, e := range resp.Msg.Entries {
		if e != nil && e.VideoId != "" {
			out[e.VideoId] = e
		}
	}
	return out, nil
}
