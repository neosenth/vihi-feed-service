package gigclient

import (
	"testing"

	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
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
