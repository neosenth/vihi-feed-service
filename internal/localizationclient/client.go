package localizationclient

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"connectrpc.com/connect"
	localeutil "git.xsenth.com/neosenth/vihi-feed-service/internal/locale"
	commonv1 "git.xsenth.com/neosenth/vihi-gen-go/common/v1"
	localizationv1 "git.xsenth.com/neosenth/vihi-gen-go/localization/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/localization/v1/localizationv1connect"
)

const serviceNameHeader = "X-Service-Name"
const serviceName = "feed-service"

type ResourceKey struct {
	ResourceType string
	ResourceID   string
	FieldName    string
}

type Client struct {
	client localizationv1connect.LocalizationServiceClient
}

func NewClient(baseURL string, timeout time.Duration) *Client {
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	httpClient := &http.Client{Timeout: timeout}
	client := localizationv1connect.NewLocalizationServiceClient(httpClient, strings.TrimRight(baseURL, "/"), connect.WithGRPC())
	return &Client{client: client}
}

func (c *Client) BatchResolveText(ctx context.Context, locale string, keys []ResourceKey) (map[ResourceKey]*commonv1.LocalizedText, error) {
	if c == nil || len(keys) == 0 {
		return map[ResourceKey]*commonv1.LocalizedText{}, nil
	}
	items := make([]*localizationv1.BatchResolveTextItem, 0, len(keys))
	seen := make(map[ResourceKey]struct{}, len(keys))
	orderedKeys := make([]ResourceKey, 0, len(keys))
	for _, key := range keys {
		key.ResourceType = strings.TrimSpace(key.ResourceType)
		key.ResourceID = strings.TrimSpace(key.ResourceID)
		key.FieldName = strings.TrimSpace(key.FieldName)
		if key.ResourceType == "" || key.ResourceID == "" || key.FieldName == "" {
			continue
		}
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		orderedKeys = append(orderedKeys, key)
		items = append(items, &localizationv1.BatchResolveTextItem{
			Key: &localizationv1.TextResourceKey{
				ResourceType: key.ResourceType,
				ResourceId:   key.ResourceID,
				FieldName:    key.FieldName,
			},
		})
	}
	if len(items) == 0 {
		return map[ResourceKey]*commonv1.LocalizedText{}, nil
	}
	req := connect.NewRequest(&localizationv1.BatchResolveTextRequest{
		Items:         items,
		LocaleContext: &commonv1.LocaleContext{Locale: localeutil.Normalize(locale, localeutil.Default)},
	})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.BatchResolveText(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("localization BatchResolveText: %w", err)
	}
	out := make(map[ResourceKey]*commonv1.LocalizedText, len(resp.Msg.GetItems()))
	for i, item := range resp.Msg.GetItems() {
		key := ResourceKey{}
		if item.GetKey() != nil {
			key = ResourceKey{
				ResourceType: item.GetKey().GetResourceType(),
				ResourceID:   item.GetKey().GetResourceId(),
				FieldName:    item.GetKey().GetFieldName(),
			}
		} else if i < len(orderedKeys) {
			key = orderedKeys[i]
		}
		if key.ResourceType == "" || key.ResourceID == "" || key.FieldName == "" {
			continue
		}
		out[key] = item.GetText()
	}
	return out, nil
}
