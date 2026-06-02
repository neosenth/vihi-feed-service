package middleware

import (
	"context"
	"net"
	"strconv"
	"strings"

	"connectrpc.com/connect"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/models"
	"github.com/google/uuid"
)

const (
	HeaderClientIP           = "X-Client-IP"
	HeaderGeoSource          = "X-Geo-Source"
	HeaderGeoCity            = "X-Geo-City"
	HeaderGeoCountry         = "X-Geo-Country"
	HeaderGeoCountryCode     = "X-Geo-Country-Code"
	HeaderGeoLatitude        = "X-Geo-Latitude"
	HeaderGeoLongitude       = "X-Geo-Longitude"
	GeoSourceIPCoarse        = "ip_coarse"
	fallbackPrincipalUnknown = "ip:unknown"
)

func rateLimitPrincipal(ctx context.Context, req connect.AnyRequest, trustProxyHeaders bool) string {
	if userID, ok := GetUserID(ctx); ok && userID != uuid.Nil {
		return "u:" + userID.String()
	}
	if !trustProxyHeaders || !headersAreTrusted(req) {
		return fallbackPrincipalUnknown
	}
	if clientIP := CanonicalClientIP(req.Header().Get(HeaderClientIP)); clientIP != "" {
		return "ip:" + clientIP
	}
	if forwarded := CanonicalClientIP(req.Header().Get("X-Forwarded-For")); forwarded != "" {
		return "ip:" + forwarded
	}
	return fallbackPrincipalUnknown
}

func headersAreTrusted(req connect.AnyRequest) bool {
	return strings.EqualFold(strings.TrimSpace(req.Header().Get(HeaderAuthenticated)), "true") ||
		strings.TrimSpace(req.Header().Get(HeaderServiceName)) != ""
}

func TrustedClientIP(req connect.AnyRequest) string {
	if req == nil || !headersAreTrusted(req) {
		return ""
	}
	return CanonicalClientIP(req.Header().Get(HeaderClientIP))
}

func TrustedGatewayGeoLocation(req connect.AnyRequest) *models.Location {
	if req == nil || !headersAreTrusted(req) {
		return nil
	}
	if !strings.EqualFold(strings.TrimSpace(req.Header().Get(HeaderGeoSource)), GeoSourceIPCoarse) {
		return nil
	}
	lat, ok := parseGeoCoordinate(req.Header().Get(HeaderGeoLatitude), -90, 90)
	if !ok {
		return nil
	}
	lng, ok := parseGeoCoordinate(req.Header().Get(HeaderGeoLongitude), -180, 180)
	if !ok {
		return nil
	}
	city := strings.TrimSpace(req.Header().Get(HeaderGeoCity))
	country := strings.TrimSpace(req.Header().Get(HeaderGeoCountry))
	return &models.Location{
		Latitude:    lat,
		Longitude:   lng,
		City:        city,
		Country:     country,
		CountryCode: strings.TrimSpace(req.Header().Get(HeaderGeoCountryCode)),
		PlaceName:   placeName(city, country),
	}
}

func CanonicalClientIP(raw string) string {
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

func parseGeoCoordinate(raw string, min, max float64) (float64, bool) {
	value, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
	if err != nil || value < min || value > max {
		return 0, false
	}
	return value, true
}

func placeName(city, country string) string {
	switch {
	case city != "" && country != "":
		return city + ", " + country
	case city != "":
		return city
	default:
		return country
	}
}
