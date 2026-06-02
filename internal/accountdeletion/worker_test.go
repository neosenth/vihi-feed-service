package accountdeletion

import (
	"context"
	"errors"
	"testing"

	"github.com/nats-io/nats.go"
)

func TestIsIdleFetchError(t *testing.T) {
	wrappedDeadline := errors.New("fetch failed: context deadline exceeded")
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{name: "nil", err: nil, want: false},
		{name: "nats_timeout", err: nats.ErrTimeout, want: true},
		{name: "context_deadline", err: context.DeadlineExceeded, want: true},
		{name: "wrapped_deadline_text", err: wrappedDeadline, want: true},
		{name: "real_error", err: errors.New("permission denied"), want: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isIdleFetchError(tc.err); got != tc.want {
				t.Fatalf("isIdleFetchError(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}
