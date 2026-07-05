package middleware

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"connectrpc.com/connect"

	"git.xsenth.com/neosenth/vihi-feed-service/internal/search/config"
	searchv1 "git.xsenth.com/neosenth/vihi-gen-go/search/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/search/v1/searchv1connect"
)

type stubSearchHandler struct {
	searchv1connect.UnimplementedSearchServiceHandler
}

func (stubSearchHandler) GetPopularSearches(
	_ context.Context,
	_ *connect.Request[searchv1.GetPopularSearchesRequest],
) (*connect.Response[searchv1.GetPopularSearchesResponse], error) {
	return connect.NewResponse(&searchv1.GetPopularSearchesResponse{}), nil
}

func newAuthTestClient(t *testing.T) searchv1connect.SearchServiceClient {
	t.Helper()
	cfg := &config.Config{}
	cfg.Service.PublicEndpoints = map[string]bool{}
	cfg.Service.InternalEndpoints = map[string]bool{
		"/search.v1.SearchService/GetPopularSearches": true,
	}
	cfg.Service.AdminEndpoints = map[string][]string{}

	path, handler := searchv1connect.NewSearchServiceHandler(
		stubSearchHandler{},
		connect.WithInterceptors(NewAuthInterceptor(cfg)),
	)
	mux := http.NewServeMux()
	mux.Handle(path, handler)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return searchv1connect.NewSearchServiceClient(srv.Client(), srv.URL)
}

// Feed's Discover lane calls GetPopularSearches with only an X-Service-Name
// header; the internal-endpoint path must accept that service principal.
func TestGetPopularSearchesAcceptsServicePrincipal(t *testing.T) {
	client := newAuthTestClient(t)
	req := connect.NewRequest(&searchv1.GetPopularSearchesRequest{Limit: 5})
	req.Header().Set(HeaderServiceName, "feed-service")
	if _, err := client.GetPopularSearches(context.Background(), req); err != nil {
		t.Fatalf("expected service-to-service call to succeed, got %v", err)
	}
}

func TestGetPopularSearchesRejectsAnonymousCaller(t *testing.T) {
	client := newAuthTestClient(t)
	_, err := client.GetPopularSearches(context.Background(), connect.NewRequest(&searchv1.GetPopularSearchesRequest{Limit: 5}))
	if connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("expected PermissionDenied, got %v", err)
	}
}

func TestGetPopularSearchesRejectsGatewayRoutedCall(t *testing.T) {
	client := newAuthTestClient(t)
	req := connect.NewRequest(&searchv1.GetPopularSearchesRequest{Limit: 5})
	req.Header().Set(HeaderServiceName, "feed-service")
	req.Header().Set(HeaderUserID, "user-1")
	_, err := client.GetPopularSearches(context.Background(), req)
	if connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("expected PermissionDenied, got %v", err)
	}
}

// Search stays a protected endpoint: a bare service principal is not enough.
func TestSearchStillRequiresUserAuth(t *testing.T) {
	client := newAuthTestClient(t)
	req := connect.NewRequest(&searchv1.SearchRequest{Query: "q"})
	req.Header().Set(HeaderServiceName, "feed-service")
	_, err := client.Search(context.Background(), req)
	if connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("expected Unauthenticated, got %v", err)
	}
}
