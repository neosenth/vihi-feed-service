package errutil

import (
	"errors"

	"connectrpc.com/connect"
)

// Common error definitions
var (
	ErrSearchQueryEmpty   = errors.New("search query cannot be empty")
	ErrSearchQueryTooLong = errors.New("search query too long")
	ErrInvalidSearchType  = errors.New("invalid search type")
	ErrServiceUnavailable = errors.New("service unavailable")
	ErrUnauthorized       = errors.New("unauthorized")
	ErrForbidden          = errors.New("forbidden")
	ErrInvalidInput       = errors.New("invalid input")
	ErrInternalError      = errors.New("internal server error")
)

// ToConnectError converts a domain error to a connect error with appropriate code
func ToConnectError(err error) *connect.Error {
	if err == nil {
		return nil
	}

	// Check for specific error types
	switch {
	case errors.Is(err, ErrSearchQueryEmpty),
		errors.Is(err, ErrSearchQueryTooLong),
		errors.Is(err, ErrInvalidSearchType),
		errors.Is(err, ErrInvalidInput):
		return connect.NewError(connect.CodeInvalidArgument, err)

	case errors.Is(err, ErrForbidden):
		return connect.NewError(connect.CodePermissionDenied, err)

	case errors.Is(err, ErrUnauthorized):
		return connect.NewError(connect.CodeUnauthenticated, err)

	case errors.Is(err, ErrServiceUnavailable):
		return connect.NewError(connect.CodeUnavailable, err)

	case errors.Is(err, ErrInternalError):
		return connect.NewError(connect.CodeInternal, err)

	default:
		// Check if it's already a connect error
		var connectErr *connect.Error
		if errors.As(err, &connectErr) {
			return connectErr
		}
		return connect.NewError(connect.CodeInternal, err)
	}
}

// NewNotFoundError creates a not found error
func NewNotFoundError(message string) *connect.Error {
	return connect.NewError(connect.CodeNotFound, errors.New(message))
}

// NewInvalidArgumentError creates an invalid argument error
func NewInvalidArgumentError(message string) *connect.Error {
	return connect.NewError(connect.CodeInvalidArgument, errors.New(message))
}

// NewPermissionDeniedError creates a permission denied error
func NewPermissionDeniedError(message string) *connect.Error {
	return connect.NewError(connect.CodePermissionDenied, errors.New(message))
}

// NewUnauthenticatedError creates an unauthenticated error
func NewUnauthenticatedError(message string) *connect.Error {
	return connect.NewError(connect.CodeUnauthenticated, errors.New(message))
}

// NewInternalError creates an internal error
func NewInternalError(message string) *connect.Error {
	return connect.NewError(connect.CodeInternal, errors.New(message))
}

// NewUnavailableError creates an unavailable error
func NewUnavailableError(message string) *connect.Error {
	return connect.NewError(connect.CodeUnavailable, errors.New(message))
}
