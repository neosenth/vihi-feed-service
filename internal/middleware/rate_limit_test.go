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
	req.Header().Set(HeaderClientIP, "203.0.113.10")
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
	req.Header().Set(HeaderClientIP, "not-an-ip")

	got := rateLimitPrincipal(context.Background(), req, true)
	if got != fallbackPrincipalUnknown {
		t.Fatalf("expected unknown principal, got %s", got)
	}
}

func TestCanonicalClientIPUsesFirstAddress(t *testing.T) {
	got := CanonicalClientIP(" 203.0.113.10 , 10.0.0.1 ")
	if got != "203.0.113.10" {
		t.Fatalf("unexpected canonical IP: %q", got)
	}
}

func TestCanonicalClientIPRejectsInvalidAddress(t *testing.T) {
	if got := CanonicalClientIP("not-an-ip"); got != "" {
		t.Fatalf("expected invalid address to be rejected, got %q", got)
	}
}

func TestTrustedClientIPRequiresTrustedHeaders(t *testing.T) {
	req := connect.NewRequest(&emptypb.Empty{})
	req.Header().Set(HeaderClientIP, "8.8.8.8")

	if got := TrustedClientIP(req); got != "" {
		t.Fatalf("expected untrusted client IP to be ignored, got %q", got)
	}

	req.Header().Set(HeaderAuthenticated, "true")
	if got := TrustedClientIP(req); got != "8.8.8.8" {
		t.Fatalf("expected trusted client IP, got %q", got)
	}
}
