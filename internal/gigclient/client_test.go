package gigclient

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect"
	commonv1 "git.xsenth.com/neosenth/vihi-gen-go/common/v1"
	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/gig/v1/gigv1connect"
	"github.com/google/uuid"
)

func TestOrderStatusFromStringMapsClientAndProCancellationStates(t *testing.T) {
	tests := map[string]gigv1.OrderStatus{
		"cancelled_by_client":              gigv1.OrderStatus_ORDER_STATUS_CANCELLED_BY_CLIENT,
		"ORDER_STATUS_CANCELLED_BY_CLIENT": gigv1.OrderStatus_ORDER_STATUS_CANCELLED_BY_CLIENT,
		"cancelled_by_pro":                 gigv1.OrderStatus_ORDER_STATUS_CANCELLED_BY_PRO,
		"ORDER_STATUS_CANCELLED_BY_PRO":    gigv1.OrderStatus_ORDER_STATUS_CANCELLED_BY_PRO,
	}

	for input, want := range tests {
		got := orderStatusFromString(input)
		if got == nil || *got != want {
			t.Fatalf("orderStatusFromString(%q) = %v, want %v", input, got, want)
		}
	}
}

func TestListCompletedGigsAsProUsesDedicatedInternalRPC(t *testing.T) {
	userID := uuid.New()
	handler := &fakeInternalGigHandler{
		listCompletedGigsAsPro: func(
			_ context.Context,
			req *connect.Request[gigv1.ListCompletedGigsAsProRequest],
		) (*connect.Response[gigv1.ListCompletedGigsAsProResponse], error) {
			if req.Msg.GetUserId() != userID.String() {
				t.Fatalf("expected user id %s, got %s", userID, req.Msg.GetUserId())
			}
			if req.Msg.GetPagination().GetPage() != 2 {
				t.Fatalf("expected page 2, got %d", req.Msg.GetPagination().GetPage())
			}
			if req.Msg.GetPagination().GetPageSize() != 5 {
				t.Fatalf("expected page size 5, got %d", req.Msg.GetPagination().GetPageSize())
			}
			return connect.NewResponse(&gigv1.ListCompletedGigsAsProResponse{
				Gigs: []*gigv1.Gig{
					{Id: "gig-1", ContentId: "content-1"},
				},
				Pagination: &commonv1.PaginationResponse{
					TotalItems: 11,
				},
			}), nil
		},
	}

	server := httptest.NewUnstartedServer(newInternalGigMux(handler))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()

	client := &Client{
		client:  gigv1connect.NewInternalGigServiceClient(server.Client(), server.URL, connect.WithGRPC()),
		timeout: time.Second,
	}

	gigs, total, err := client.ListCompletedGigsAsPro(context.Background(), userID, 2, 5)
	if err != nil {
		t.Fatalf("ListCompletedGigsAsPro returned error: %v", err)
	}
	if total != 11 {
		t.Fatalf("expected total 11, got %d", total)
	}
	if len(gigs) != 1 || gigs[0].GetId() != "gig-1" {
		t.Fatalf("expected one gig result, got %+v", gigs)
	}
}

type fakeInternalGigHandler struct {
	gigv1connect.UnimplementedInternalGigServiceHandler
	listCompletedGigsAsPro func(
		context.Context,
		*connect.Request[gigv1.ListCompletedGigsAsProRequest],
	) (*connect.Response[gigv1.ListCompletedGigsAsProResponse], error)
}

func (h *fakeInternalGigHandler) ListCompletedGigsAsPro(
	ctx context.Context,
	req *connect.Request[gigv1.ListCompletedGigsAsProRequest],
) (*connect.Response[gigv1.ListCompletedGigsAsProResponse], error) {
	return h.listCompletedGigsAsPro(ctx, req)
}

func newInternalGigMux(handler gigv1connect.InternalGigServiceHandler) http.Handler {
	path, serviceHandler := gigv1connect.NewInternalGigServiceHandler(handler)
	mux := http.NewServeMux()
	mux.Handle(path, serviceHandler)
	return mux
}
