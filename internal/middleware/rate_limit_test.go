package middleware

import (
	"context"
	"testing"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/emptypb"
)

func TestRateLimitPrincipalPrefersAuthenticatedUserID(t *testing.T) {
	req := connect.NewRequest(&emptypb.Empty{})
	req.Header().Set(HeaderAuthenticated, "true")
	req.Header().Set("X-Client-IP", "203.0.113.10")
	ctx := context.WithValue(context.Background(), userIDKey, uuid.MustParse("2f15d8e1-1fdd-4c85-8bd3-8ee7b6cdf2f6"))

	got := rateLimitPrincipal(ctx, req, true)
	if got != "u:2f15d8e1-1fdd-4c85-8bd3-8ee7b6cdf2f6" {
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

func TestRateLimitPrincipalRejectsInvalidProxyAddress(t *testing.T) {
	req := connect.NewRequest(&emptypb.Empty{})
	req.Header().Set(HeaderAuthenticated, "true")
	req.Header().Set("X-Client-IP", "not-an-ip")

	got := rateLimitPrincipal(context.Background(), req, true)
	if got != fallbackPrincipalUnknown {
		t.Fatalf("expected unknown principal, got %s", got)
	}
}
