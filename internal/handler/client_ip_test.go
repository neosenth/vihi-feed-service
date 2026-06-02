package handler

import (
	"testing"

	"connectrpc.com/connect"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/middleware"
	"google.golang.org/protobuf/types/known/emptypb"
)

func TestGatewayGeoLocationRequiresTrustedHeaders(t *testing.T) {
	req := connect.NewRequest(&emptypb.Empty{})
	req.Header().Set(middleware.HeaderGeoSource, middleware.GeoSourceIPCoarse)
	req.Header().Set(middleware.HeaderGeoLatitude, "37.422000")
	req.Header().Set(middleware.HeaderGeoLongitude, "-122.085000")
	req.Header().Set(middleware.HeaderGeoCity, "Mountain View")
	req.Header().Set(middleware.HeaderGeoCountry, "United States")
	req.Header().Set(middleware.HeaderGeoCountryCode, "US")

	if got := gatewayGeoLocation(req); got != nil {
		t.Fatalf("expected untrusted gateway geo headers to be ignored, got %+v", got)
	}

	req.Header().Set(middleware.HeaderAuthenticated, "true")
	got := gatewayGeoLocation(req)
	if got == nil {
		t.Fatal("expected trusted gateway geo location")
	}
	if got.City != "Mountain View" || got.CountryCode != "US" {
		t.Fatalf("unexpected gateway geo metadata: %+v", got)
	}
	if got.Latitude != 37.422 || got.Longitude != -122.085 {
		t.Fatalf("unexpected gateway geo coordinates: %+v", got)
	}
}
