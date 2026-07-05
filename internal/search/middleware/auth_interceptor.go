package middleware

import (
	"context"
	"errors"

	"connectrpc.com/connect"

	"git.xsenth.com/neosenth/vihi-feed-service/internal/search/config"
)

// Context keys for storing user information
type contextKey string

const (
	userIDKey   contextKey = "user_id"
	usernameKey contextKey = "username"
	roleKey     contextKey = "role"
	clientIPKey contextKey = "client_ip"
)

// Headers set by the gateway after JWT validation
const (
	HeaderUserID        = "X-User-ID"
	HeaderUserUsername  = "X-User-Username"
	HeaderUserRole      = "X-User-Role"
	HeaderAuthenticated = "X-Authenticated"
	HeaderClientIP      = "X-Client-IP"
)

// Headers for service-to-service communication
const (
	HeaderServiceName = "X-Service-Name" // Name of the calling service
)

// NewAuthInterceptor creates an auth interceptor that processes gateway headers
// and validates public, internal, and protected endpoints per the Gateway Integration Guide.
func NewAuthInterceptor(cfg *config.Config) connect.UnaryInterceptorFunc {
	return func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			procedure := req.Spec().Procedure

			// 1. Public endpoints - no auth required; still inject user context when present (for personalization)
			if cfg.Service.PublicEndpoints[procedure] {
				ctx = injectUserContextIfPresent(ctx, req)
				return next(ctx, req)
			}

			// 2. Internal endpoints - service-to-service only
			if cfg.Service.InternalEndpoints[procedure] {
				return handleInternalEndpoint(ctx, req, next)
			}

			// 3. Protected endpoints - require user authentication
			return handleProtectedEndpoint(ctx, req, next, cfg)
		}
	}
}

func injectUserContextIfPresent(ctx context.Context, req connect.AnyRequest) context.Context {
	userID := req.Header().Get(HeaderUserID)
	if userID == "" {
		return ctx
	}
	ctx = context.WithValue(ctx, userIDKey, userID)
	if username := req.Header().Get(HeaderUserUsername); username != "" {
		ctx = context.WithValue(ctx, usernameKey, username)
	}
	if role := req.Header().Get(HeaderUserRole); role != "" {
		ctx = context.WithValue(ctx, roleKey, role)
	}
	if clientIP := req.Header().Get(HeaderClientIP); clientIP != "" {
		ctx = context.WithValue(ctx, clientIPKey, clientIP)
	}
	return ctx
}

func handleInternalEndpoint(
	ctx context.Context,
	req connect.AnyRequest,
	next connect.UnaryFunc,
) (connect.AnyResponse, error) {
	serviceName := req.Header().Get(HeaderServiceName)
	if serviceName == "" {
		return nil, connect.NewError(
			connect.CodePermissionDenied,
			errors.New("internal endpoint - service header required"),
		)
	}

	// Block requests that came through gateway (have auth headers)
	if req.Header().Get(HeaderUserID) != "" || req.Header().Get(HeaderAuthenticated) != "" {
		return nil, connect.NewError(
			connect.CodePermissionDenied,
			errors.New("internal endpoint - cannot be accessed via gateway"),
		)
	}

	return next(ctx, req)
}

func handleProtectedEndpoint(
	ctx context.Context,
	req connect.AnyRequest,
	next connect.UnaryFunc,
	cfg *config.Config,
) (connect.AnyResponse, error) {
	userID := req.Header().Get(HeaderUserID)
	if userID == "" {
		return nil, connect.NewError(
			connect.CodeUnauthenticated,
			errors.New("authentication required"),
		)
	}

	authenticated := req.Header().Get(HeaderAuthenticated)
	if authenticated != "true" {
		return nil, connect.NewError(
			connect.CodeUnauthenticated,
			errors.New("authentication required"),
		)
	}

	// Add user info to context
	ctx = context.WithValue(ctx, userIDKey, userID)
	if username := req.Header().Get(HeaderUserUsername); username != "" {
		ctx = context.WithValue(ctx, usernameKey, username)
	}
	if role := req.Header().Get(HeaderUserRole); role != "" {
		ctx = context.WithValue(ctx, roleKey, role)
	}
	if clientIP := req.Header().Get(HeaderClientIP); clientIP != "" {
		ctx = context.WithValue(ctx, clientIPKey, clientIP)
	}

	// Admin endpoints - require one of the configured roles
	if requiredRoles := cfg.Service.AdminEndpoints[req.Spec().Procedure]; len(requiredRoles) > 0 {
		role := req.Header().Get(HeaderUserRole)
		if !containsRole(requiredRoles, role) {
			return nil, connect.NewError(
				connect.CodePermissionDenied,
				errors.New("insufficient permissions"),
			)
		}
	}

	return next(ctx, req)
}

func containsRole(roles []string, role string) bool {
	for _, r := range roles {
		if r == role {
			return true
		}
	}
	return false
}

// GetUserIDFromContext retrieves the canonical user identity from context (use for auth and business logic).
// GetUsernameFromContext is for display only; do not use username as a stable identifier.
func GetUserIDFromContext(ctx context.Context) string {
	if userID, ok := ctx.Value(userIDKey).(string); ok {
		return userID
	}
	return ""
}

// GetUsernameFromContext retrieves the username from context
func GetUsernameFromContext(ctx context.Context) string {
	if username, ok := ctx.Value(usernameKey).(string); ok {
		return username
	}
	return ""
}

// GetRoleFromContext retrieves the role from context
func GetRoleFromContext(ctx context.Context) string {
	if role, ok := ctx.Value(roleKey).(string); ok {
		return role
	}
	return ""
}

// GetClientIPFromContext retrieves the client IP from context
func GetClientIPFromContext(ctx context.Context) string {
	if clientIP, ok := ctx.Value(clientIPKey).(string); ok {
		return clientIP
	}
	return ""
}
