package handler

import (
	"context"

	"connectrpc.com/connect"

	"git.xsenth.com/neosenth/vihi-feed-service/internal/search/errutil"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/search/service"

	searchv1 "git.xsenth.com/neosenth/vihi-gen-go/search/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/search/v1/searchv1connect"
)

// SearchHandler implements the SearchService RPC handlers
type SearchHandler struct {
	searchService *service.SearchService
}

// NewSearchHandler creates a new search handler
func NewSearchHandler(searchService *service.SearchService) *SearchHandler {
	return &SearchHandler{
		searchService: searchService,
	}
}

// Ensure we implement the interface
var _ searchv1connect.SearchServiceHandler = (*SearchHandler)(nil)

// Search handles unified search requests
func (h *SearchHandler) Search(
	ctx context.Context,
	req *connect.Request[searchv1.SearchRequest],
) (*connect.Response[searchv1.SearchResponse], error) {
	response, err := h.searchService.Search(ctx, req.Msg)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(response), nil
}

// SearchAutocomplete handles autocomplete search requests
func (h *SearchHandler) SearchAutocomplete(
	ctx context.Context,
	req *connect.Request[searchv1.SearchAutocompleteRequest],
) (*connect.Response[searchv1.SearchAutocompleteResponse], error) {
	response, err := h.searchService.SearchAutocomplete(ctx, req.Msg)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(response), nil
}

// GetPopularSearches handles discover trending search requests.
func (h *SearchHandler) GetPopularSearches(
	ctx context.Context,
	req *connect.Request[searchv1.GetPopularSearchesRequest],
) (*connect.Response[searchv1.GetPopularSearchesResponse], error) {
	response, err := h.searchService.GetPopularSearches(ctx, req.Msg)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(response), nil
}
