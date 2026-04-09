package middleware

import (
	"context"
	"net"
	"strings"

	"connectrpc.com/connect"
	"github.com/google/uuid"
)

const fallbackPrincipalUnknown = "ip:unknown"

func rateLimitPrincipal(ctx context.Context, req connect.AnyRequest, trustProxyHeaders bool) string {
	if userID, ok := GetUserID(ctx); ok && userID != uuid.Nil {
		return "u:" + userID.String()
	}
	if !trustProxyHeaders || !headersAreTrusted(req) {
		return fallbackPrincipalUnknown
	}
	if clientIP := canonicalClientIP(req.Header().Get("X-Client-IP")); clientIP != "" {
		return "ip:" + clientIP
	}
	if forwarded := canonicalClientIP(req.Header().Get("X-Forwarded-For")); forwarded != "" {
		return "ip:" + forwarded
	}
	return fallbackPrincipalUnknown
}

func headersAreTrusted(req connect.AnyRequest) bool {
	return strings.EqualFold(strings.TrimSpace(req.Header().Get(HeaderAuthenticated)), "true") ||
		strings.TrimSpace(req.Header().Get(HeaderServiceName)) != ""
}

func canonicalClientIP(raw string) string {
	if raw == "" {
		return ""
	}
	first := raw
	if idx := strings.Index(first, ","); idx >= 0 {
		first = first[:idx]
	}
	first = strings.TrimSpace(first)
	if first == "" {
		return ""
	}
	ip := net.ParseIP(first)
	if ip == nil {
		return ""
	}
	return ip.String()
}
