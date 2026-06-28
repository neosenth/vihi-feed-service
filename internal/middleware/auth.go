package middleware

import (
	"context"
	"errors"
	"strings"

	"connectrpc.com/connect"
	"github.com/google/uuid"

	"git.xsenth.com/neosenth/vihi-feed-service/internal/config"
)

// Context key for user ID
type contextKey string

const userIDKey contextKey = "user_id"

// Headers set by the gateway after JWT validation
const (
	HeaderUserID        = "X-User-ID"
	HeaderAuthenticated = "X-Authenticated"
)

// Headers for service-to-service communication
const (
	HeaderServiceName = "X-Service-Name" // Name of the calling service
)

// guestPublicProcedures are FeedService RPCs reachable WITHOUT an account
// (guest browsing). Their handlers must tolerate a nil user (degrade to the
// public, non-personalized view). The gateway has its own matching public
// allowlist; this is the service-side counterpart.
var guestPublicProcedures = map[string]bool{
	"/feed.v1.FeedService/GetWatchProsFeed": true, // public shoppable Takes (Home rail + guest Takes preview)
}

// AuthInterceptor extracts user ID from request metadata
// Also supports internal RPCs (service-to-service only)
func AuthInterceptor(_ *config.Config) connect.UnaryInterceptorFunc {
	return func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			procedure := req.Spec().Procedure

			// Check if this is an internal-only endpoint (service-to-service only)
			if strings.HasPrefix(procedure, "/feed.v1.InternalFeedService/") {
				// Internal endpoint - validate service header
				serviceName := req.Header().Get(HeaderServiceName)
				if serviceName == "" {
					return nil, connect.NewError(
						connect.CodePermissionDenied,
						errors.New("internal endpoint - service header required"),
					)
				}

				// Block if request has gateway auth headers (means it came via gateway routing)
				// Gateway auth headers indicate the request was routed through the gateway
				// Internal endpoints should only be accessible via direct service-to-service calls
				userID := req.Header().Get(HeaderUserID)
				authenticated := req.Header().Get(HeaderAuthenticated)
				if userID != "" || authenticated != "" {
					return nil, connect.NewError(
						connect.CodePermissionDenied,
						errors.New("internal endpoint - cannot be accessed via gateway"),
					)
				}

				// Internal endpoint - skip user authentication
				// Service-to-service calls don't need user context
				return next(ctx, req)
			}

			// External FeedService endpoints are normally user-authenticated, but
			// a small allowlist is guest-public (catalog/Takes preview browsing).
			// Those handlers tolerate a nil user (no personalization), so pass
			// through with whatever identity is present — an authenticated user
			// still gets their personalized view; a guest gets the public one.
			userID := req.Header().Get(HeaderUserID)
			authenticated := req.Header().Get(HeaderAuthenticated)

			if guestPublicProcedures[procedure] {
				if userID != "" && strings.EqualFold(authenticated, "true") {
					if uid, err := uuid.Parse(userID); err == nil {
						ctx = context.WithValue(ctx, userIDKey, uid)
					}
				}
				return next(ctx, req)
			}

			if userID == "" {
				return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("missing user identity"))
			}

			uid, err := uuid.Parse(userID)
			if err != nil {
				return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("invalid user identity"))
			}

			if !strings.EqualFold(authenticated, "true") {
				return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
			}

			ctx = context.WithValue(ctx, userIDKey, uid)
			return next(ctx, req)
		}
	}
}

// GetUserID extracts user ID from context
func GetUserID(ctx context.Context) (uuid.UUID, bool) {
	userID, ok := ctx.Value(userIDKey).(uuid.UUID)
	return userID, ok
}

// MustGetUserID extracts user ID from context or returns zero UUID
func MustGetUserID(ctx context.Context) uuid.UUID {
	userID, ok := GetUserID(ctx)
	if !ok {
		return uuid.Nil
	}
	return userID
}
