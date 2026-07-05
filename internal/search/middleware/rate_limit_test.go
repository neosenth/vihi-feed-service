package middleware

import (
	"context"
	"testing"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/emptypb"
)

func TestRateLimitPrincipalPrefersAuthenticatedUserID(t *testing.T) {
	req := connect.NewRequest(&emptypb.Empty{})
	req.Header().Set(HeaderAuthenticated, "true")
	req.Header().Set(HeaderClientIP, "203.0.113.10")
	ctx := context.WithValue(context.Background(), userIDKey, "user-1")

	got := rateLimitPrincipal(ctx, req, true)
	if got != "u:user-1" {
		t.Fatalf("unexpected principal: %s", got)
	}
}

func TestRateLimitPrincipalCanonicalizesTrustedForwardedHeaders(t *testing.T) {
	req := connect.NewRequest(&emptypb.Empty{})
	req.Header().Set(HeaderAuthenticated, "true")
	req.Header().Set("X-Forwarded-For", " 198.51.100.10 , 10.0.0.7 ")

	got := rateLimitPrincipal(context.Background(), req, true)
	if got != "ip:198.51.100.10" {
		t.Fatalf("unexpected principal: %s", got)
	}
}

func TestRateLimitPrincipalIgnoresUntrustedForwardedHeaders(t *testing.T) {
	req := connect.NewRequest(&emptypb.Empty{})
	req.Header().Set("X-Forwarded-For", "198.51.100.10, 10.0.0.7")

	got := rateLimitPrincipal(context.Background(), req, true)
	if got != fallbackPrincipalUnknown {
		t.Fatalf("expected unknown principal, got %s", got)
	}
}
