package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"git.xsenth.com/neosenth/vihi-feed-service/internal/config"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/models"
	"git.xsenth.com/neosenth/vihi-feed-service/internal/repository"
	"git.xsenth.com/neosenth/vihi-feed-service/pkg/errutil"
	"github.com/google/uuid"
)

type fakeUserLocationRepository struct {
	stored      *models.UserLocation
	getErr      error
	upsertErr   error
	getCalls    int
	upsertCalls int
	upserted    *models.UserLocation
	nearby      []repository.NearbyRecipient
	nearbyErr   error
	nearbyCalls int
}

func (f *fakeUserLocationRepository) GetUserLocation(ctx context.Context, userID uuid.UUID) (*models.UserLocation, error) {
	f.getCalls++
	if f.getErr != nil {
		return nil, f.getErr
	}
	return f.stored, nil
}

func (f *fakeUserLocationRepository) UpsertUserLocation(ctx context.Context, loc *models.UserLocation) error {
	f.upsertCalls++
	f.upserted = loc
	return f.upsertErr
}

func (f *fakeUserLocationRepository) GetNearbyRecipientsWithinRadius(ctx context.Context, lat, lng, maxRadiusKm float64, defaultRadiusKm, limit int) ([]repository.NearbyRecipient, error) {
	f.nearbyCalls++
	if f.nearbyErr != nil {
		return nil, f.nearbyErr
	}
	return f.nearby, nil
}

type fakeFeedCache struct {
	location         *models.Location
	settings         *models.FeedDiscoverySettings
	discoverHome     *models.DiscoverHome
	discoverSection  *models.DiscoverSectionPage
	getLocationErr   error
	setLocationErr   error
	invalidateErr    error
	setLocationCalls int
	invalidations    []string
}

func (f *fakeFeedCache) GetFeed(ctx context.Context, userID uuid.UUID, feedType, variant string) ([]models.FeedContent, error) {
	return nil, nil
}

func (f *fakeFeedCache) SetFeed(ctx context.Context, userID uuid.UUID, feedType, variant string, videos []models.FeedContent, ttl time.Duration) error {
	return nil
}

func (f *fakeFeedCache) InvalidateFeed(ctx context.Context, userID uuid.UUID, feedType, variant string) error {
	f.invalidations = append(f.invalidations, feedType+":"+variant)
	return f.invalidateErr
}

func (f *fakeFeedCache) InvalidateAllFeeds(ctx context.Context, userID uuid.UUID) error {
	return nil
}

func (f *fakeFeedCache) GetTrending(ctx context.Context, period, region string) ([]models.FeedContent, error) {
	return nil, nil
}

func (f *fakeFeedCache) SetTrending(ctx context.Context, period, region string, videos []models.FeedContent, ttl time.Duration) error {
	return nil
}

func (f *fakeFeedCache) GetUserLocation(ctx context.Context, userID uuid.UUID) (*models.Location, error) {
	if f.getLocationErr != nil {
		return nil, f.getLocationErr
	}
	return f.location, nil
}

func (f *fakeFeedCache) SetUserLocation(ctx context.Context, userID uuid.UUID, loc *models.Location, ttl time.Duration) error {
	f.setLocationCalls++
	f.location = loc
	return f.setLocationErr
}

func (f *fakeFeedCache) GetFeedDiscoverySettings(ctx context.Context, userID uuid.UUID) (*models.FeedDiscoverySettings, error) {
	return f.settings, nil
}

func (f *fakeFeedCache) SetFeedDiscoverySettings(ctx context.Context, userID uuid.UUID, settings *models.FeedDiscoverySettings, ttl time.Duration) error {
	f.settings = settings
	return nil
}

func (f *fakeFeedCache) DeleteFeedDiscoverySettings(ctx context.Context, userID uuid.UUID) error {
	f.settings = nil
	return nil
}

func (f *fakeFeedCache) GetDiscoverHome(ctx context.Context, userID uuid.UUID, variant string) (*models.DiscoverHome, error) {
	return f.discoverHome, nil
}

func (f *fakeFeedCache) SetDiscoverHome(ctx context.Context, userID uuid.UUID, variant string, home *models.DiscoverHome, ttl time.Duration) error {
	f.discoverHome = home
	return nil
}

func (f *fakeFeedCache) DeleteDiscoverHome(ctx context.Context, userID uuid.UUID) error {
	f.discoverHome = nil
	return nil
}

func (f *fakeFeedCache) GetDiscoverSection(ctx context.Context, userID uuid.UUID, variant string) (*models.DiscoverSectionPage, error) {
	return f.discoverSection, nil
}

func (f *fakeFeedCache) SetDiscoverSection(ctx context.Context, userID uuid.UUID, variant string, page *models.DiscoverSectionPage, ttl time.Duration) error {
	f.discoverSection = page
	return nil
}

func (f *fakeFeedCache) DeleteDiscoverSection(ctx context.Context, userID uuid.UUID) error {
	f.discoverSection = nil
	return nil
}

func TestIsValidLocation_AllowsZeroCoordinates(t *testing.T) {
	if !isValidLocation(&models.Location{Latitude: 0, Longitude: 0}) {
		t.Fatal("expected 0,0 to be treated as valid coordinates")
	}
	if isValidLocation(&models.Location{Latitude: 91, Longitude: 0}) {
		t.Fatal("expected out-of-range latitude to be rejected")
	}
}

func TestResolveEffectiveViewerLocation_UsesFreshStoredLocation(t *testing.T) {
	now := time.Date(2026, 4, 7, 12, 0, 0, 0, time.UTC)
	cache := &fakeFeedCache{}
	repo := &fakeUserLocationRepository{
		stored: &models.UserLocation{
			UserID:    uuid.New(),
			Latitude:  12.9716,
			Longitude: 77.5946,
			UpdatedAt: now.Add(-10 * time.Minute),
		},
	}
	svc := &FeedService{
		locationRepo: repo,
		cache:        cache,
		now: func() time.Time {
			return now
		},
	}

	resolved, err := svc.ResolveEffectiveViewerLocation(context.Background(), uuid.New(), nil)
	if err != nil {
		t.Fatalf("ResolveEffectiveViewerLocation returned error: %v", err)
	}
	if resolved == nil {
		t.Fatal("expected stored location to be resolved")
	}
	if resolved.Source != viewerLocationSourceStored {
		t.Fatalf("expected stored source, got %q", resolved.Source)
	}
	if !resolved.FreshForRanking {
		t.Fatal("expected stored location to be fresh for ranking")
	}
	if repo.getCalls != 1 {
		t.Fatalf("expected repo fallback to be used once, got %d", repo.getCalls)
	}
	if cache.setLocationCalls != 1 {
		t.Fatalf("expected repo result to repopulate cache, got %d writes", cache.setLocationCalls)
	}
}

func TestResolveEffectiveViewerLocation_IgnoresExpiredStoredLocation(t *testing.T) {
	now := time.Date(2026, 4, 7, 12, 0, 0, 0, time.UTC)
	svc := &FeedService{
		locationRepo: &fakeUserLocationRepository{
			stored: &models.UserLocation{
				UserID:    uuid.New(),
				Latitude:  12.9716,
				Longitude: 77.5946,
				UpdatedAt: now.Add(-25 * time.Hour),
			},
		},
		cache: &fakeFeedCache{},
		now: func() time.Time {
			return now
		},
	}

	resolved, err := svc.ResolveEffectiveViewerLocation(context.Background(), uuid.New(), nil)
	if err != nil {
		t.Fatalf("ResolveEffectiveViewerLocation returned error: %v", err)
	}
	if resolved != nil {
		t.Fatal("expected expired stored location to be ignored")
	}
}

func TestResolveEffectiveViewerLocation_RequestGPSBeatsStoredAndIP(t *testing.T) {
	now := time.Date(2026, 4, 7, 12, 0, 0, 0, time.UTC)
	gatewayGeoLoc := &models.Location{Latitude: 37.7749, Longitude: -122.4194}
	svc := &FeedService{
		locationRepo: &fakeUserLocationRepository{
			stored: &models.UserLocation{
				UserID:    uuid.New(),
				Latitude:  12.9716,
				Longitude: 77.5946,
				UpdatedAt: now.Add(-10 * time.Minute),
			},
		},
		cache: &fakeFeedCache{},
		now: func() time.Time {
			return now
		},
	}

	requestLoc := &models.Location{Latitude: 48.8566, Longitude: 2.3522}
	resolved, err := svc.ResolveEffectiveViewerLocationWithGatewayGeo(context.Background(), uuid.New(), requestLoc, gatewayGeoLoc)
	if err != nil {
		t.Fatalf("ResolveEffectiveViewerLocationWithGatewayGeo returned error: %v", err)
	}
	if resolved == nil || resolved.Source != viewerLocationSourceRequest {
		t.Fatalf("expected request GPS source, got %#v", resolved)
	}
}

func TestResolveEffectiveViewerLocation_FreshStoredGPSBeatsIP(t *testing.T) {
	now := time.Date(2026, 4, 7, 12, 0, 0, 0, time.UTC)
	gatewayGeoLoc := &models.Location{Latitude: 37.7749, Longitude: -122.4194}
	svc := &FeedService{
		locationRepo: &fakeUserLocationRepository{
			stored: &models.UserLocation{
				UserID:    uuid.New(),
				Latitude:  12.9716,
				Longitude: 77.5946,
				UpdatedAt: now.Add(-10 * time.Minute),
			},
		},
		cache: &fakeFeedCache{},
		now: func() time.Time {
			return now
		},
	}

	resolved, err := svc.ResolveEffectiveViewerLocationWithGatewayGeo(context.Background(), uuid.New(), nil, gatewayGeoLoc)
	if err != nil {
		t.Fatalf("ResolveEffectiveViewerLocationWithGatewayGeo returned error: %v", err)
	}
	if resolved == nil || resolved.Source != viewerLocationSourceStored || !resolved.FreshForRanking {
		t.Fatalf("expected fresh stored GPS source, got %#v", resolved)
	}
}

func TestResolveEffectiveViewerLocation_GatewayGeoBeatsStaleStoredGPS(t *testing.T) {
	now := time.Date(2026, 4, 7, 12, 0, 0, 0, time.UTC)
	gatewayGeoLoc := &models.Location{Latitude: 37.7749, Longitude: -122.4194}
	repo := &fakeUserLocationRepository{
		stored: &models.UserLocation{
			UserID:    uuid.New(),
			Latitude:  12.9716,
			Longitude: 77.5946,
			UpdatedAt: now.Add(-2 * time.Hour),
		},
	}
	cache := &fakeFeedCache{}
	svc := &FeedService{
		locationRepo: repo,
		cache:        cache,
		now: func() time.Time {
			return now
		},
	}

	resolved, err := svc.ResolveEffectiveViewerLocationWithGatewayGeo(context.Background(), uuid.New(), nil, gatewayGeoLoc)
	if err != nil {
		t.Fatalf("ResolveEffectiveViewerLocationWithGatewayGeo returned error: %v", err)
	}
	if resolved == nil || resolved.Source != viewerLocationSourceIP || !resolved.FreshForRanking {
		t.Fatalf("expected gateway geo source, got %#v", resolved)
	}
	if repo.upsertCalls != 0 || cache.setLocationCalls != 1 {
		t.Fatalf("expected gateway geo resolution not to persist; repo writes=%d cache writes=%d", repo.upsertCalls, cache.setLocationCalls)
	}
}

func TestResolveEffectiveViewerLocation_StaleStoredGPSUsedOnlyForNoticeWhenNoIP(t *testing.T) {
	now := time.Date(2026, 4, 7, 12, 0, 0, 0, time.UTC)
	svc := &FeedService{
		locationRepo: &fakeUserLocationRepository{
			stored: &models.UserLocation{
				UserID:    uuid.New(),
				Latitude:  12.9716,
				Longitude: 77.5946,
				UpdatedAt: now.Add(-2 * time.Hour),
			},
		},
		cache: &fakeFeedCache{},
		now: func() time.Time {
			return now
		},
	}

	resolved, err := svc.ResolveEffectiveViewerLocationWithGatewayGeo(context.Background(), uuid.New(), nil, nil)
	if err != nil {
		t.Fatalf("ResolveEffectiveViewerLocationWithGatewayGeo returned error: %v", err)
	}
	if resolved == nil || resolved.Source != viewerLocationSourceStored || resolved.FreshForRanking {
		t.Fatalf("expected stale stored GPS source, got %#v", resolved)
	}
	if freshRankingLocation(resolved) != nil {
		t.Fatal("expected stale stored GPS not to be used for ranking")
	}
}

func TestResolveEffectiveViewerLocation_RejectsInvalidGatewayGeo(t *testing.T) {
	svc := &FeedService{
		cache: &fakeFeedCache{},
		now:   time.Now,
	}

	resolved, err := svc.ResolveEffectiveViewerLocationWithGatewayGeo(context.Background(), uuid.New(), nil, &models.Location{
		Latitude:  91,
		Longitude: -122.4194,
	})
	if err != nil {
		t.Fatalf("ResolveEffectiveViewerLocationWithGatewayGeo returned error: %v", err)
	}
	if resolved != nil {
		t.Fatalf("expected invalid gateway geo to produce no fallback, got %#v", resolved)
	}
}

func TestResolveEffectiveViewerLocation_GatewayGeoFallbackIsNotPersisted(t *testing.T) {
	now := time.Date(2026, 4, 7, 12, 0, 0, 0, time.UTC)
	gatewayGeoLoc := &models.Location{Latitude: 37.7749, Longitude: -122.4194}
	repo := &fakeUserLocationRepository{}
	cache := &fakeFeedCache{}
	svc := &FeedService{
		locationRepo: repo,
		cache:        cache,
		now: func() time.Time {
			return now
		},
	}

	resolved, err := svc.ResolveEffectiveViewerLocationWithGatewayGeo(context.Background(), uuid.New(), nil, gatewayGeoLoc)
	if err != nil {
		t.Fatalf("ResolveEffectiveViewerLocationWithGatewayGeo returned error: %v", err)
	}
	if resolved == nil || resolved.Source != viewerLocationSourceIP {
		t.Fatalf("expected gateway geo source, got %#v", resolved)
	}
	if repo.upsertCalls != 0 {
		t.Fatalf("expected no user_locations write for gateway geo fallback, got %d", repo.upsertCalls)
	}
	if cache.setLocationCalls != 0 {
		t.Fatalf("expected no user location cache write for gateway geo fallback, got %d", cache.setLocationCalls)
	}
}

func TestResolveEffectiveViewerLocation_GatewayGeoFallbackSurvivesStoredLookupError(t *testing.T) {
	now := time.Date(2026, 4, 7, 12, 0, 0, 0, time.UTC)
	gatewayGeoLoc := &models.Location{Latitude: 37.7749, Longitude: -122.4194}
	svc := &FeedService{
		locationRepo: &fakeUserLocationRepository{
			getErr: errors.New("database unavailable"),
		},
		cache: &fakeFeedCache{},
		now: func() time.Time {
			return now
		},
	}

	resolved, err := svc.ResolveEffectiveViewerLocationWithGatewayGeo(context.Background(), uuid.New(), nil, gatewayGeoLoc)
	if err != nil {
		t.Fatalf("expected gateway geo fallback to absorb stored lookup error, got %v", err)
	}
	if resolved == nil || resolved.Source != viewerLocationSourceIP {
		t.Fatalf("expected gateway geo source, got %#v", resolved)
	}
}

func TestUpdateUserLocation_IgnoresSmallMovementWhileFresh(t *testing.T) {
	now := time.Date(2026, 4, 7, 12, 0, 0, 0, time.UTC)
	cache := &fakeFeedCache{
		location: &models.Location{
			Latitude:  12.9716,
			Longitude: 77.5946,
			UpdatedAt: now.Add(-10 * time.Minute),
		},
	}
	repo := &fakeUserLocationRepository{}
	svc := &FeedService{
		locationRepo: repo,
		cache:        cache,
		now: func() time.Time {
			return now
		},
	}

	err := svc.UpdateUserLocation(context.Background(), uuid.New(), &models.Location{
		Latitude:  12.9720,
		Longitude: 77.5946,
	})
	if err != nil {
		t.Fatalf("UpdateUserLocation returned error: %v", err)
	}
	if repo.upsertCalls != 0 {
		t.Fatalf("expected no DB write for small movement, got %d", repo.upsertCalls)
	}
	if cache.setLocationCalls != 0 {
		t.Fatalf("expected no cache write for small movement, got %d", cache.setLocationCalls)
	}
	if len(cache.invalidations) != 0 {
		t.Fatalf("expected no invalidations for small movement, got %v", cache.invalidations)
	}
}

func TestUpdateUserLocation_PersistsMaterialMovementAndInvalidatesLocationSensitiveFeeds(t *testing.T) {
	now := time.Date(2026, 4, 7, 12, 0, 0, 0, time.UTC)
	cache := &fakeFeedCache{
		location: &models.Location{
			Latitude:  12.9716,
			Longitude: 77.5946,
			UpdatedAt: now.Add(-10 * time.Minute),
		},
	}
	repo := &fakeUserLocationRepository{}
	svc := &FeedService{
		locationRepo: repo,
		cache:        cache,
		now: func() time.Time {
			return now
		},
	}

	err := svc.UpdateUserLocation(context.Background(), uuid.New(), &models.Location{
		Latitude:  12.9750,
		Longitude: 77.5946,
	})
	if err != nil {
		t.Fatalf("UpdateUserLocation returned error: %v", err)
	}
	if repo.upsertCalls != 1 {
		t.Fatalf("expected one DB write, got %d", repo.upsertCalls)
	}
	if cache.setLocationCalls != 1 {
		t.Fatalf("expected one cache write, got %d", cache.setLocationCalls)
	}
	if len(cache.invalidations) != 3 {
		t.Fatalf("expected 3 invalidations, got %v", cache.invalidations)
	}
	expected := map[string]bool{
		models.FeedTypeFYP + ":":       true,
		models.FeedTypeFollowing + ":": true,
		models.FeedTypeNearby + ":":    true,
	}
	for _, key := range cache.invalidations {
		if !expected[key] {
			t.Fatalf("unexpected invalidation key %q", key)
		}
	}
}

func TestUpdateUserLocation_InvalidationFailureDoesNotFailRequest(t *testing.T) {
	now := time.Date(2026, 4, 7, 12, 0, 0, 0, time.UTC)
	cache := &fakeFeedCache{
		invalidateErr: errors.New("redis unavailable"),
	}
	repo := &fakeUserLocationRepository{}
	svc := &FeedService{
		locationRepo: repo,
		cache:        cache,
		now: func() time.Time {
			return now
		},
	}

	err := svc.UpdateUserLocation(context.Background(), uuid.New(), &models.Location{
		Latitude:  12.9716,
		Longitude: 77.5946,
	})
	if err != nil {
		t.Fatalf("expected invalidation failures to be swallowed, got %v", err)
	}
	if repo.upsertCalls != 1 {
		t.Fatalf("expected the location write to succeed, got %d writes", repo.upsertCalls)
	}
}

func TestUpdateUserLocation_RejectsInvalidCoordinates(t *testing.T) {
	svc := &FeedService{}
	err := svc.UpdateUserLocation(context.Background(), uuid.New(), &models.Location{
		Latitude:  120,
		Longitude: 77.5946,
	})
	if !errors.Is(err, errutil.ErrInvalidLocation) {
		t.Fatalf("expected invalid location error, got %v", err)
	}
}

func TestApplyGigRadiusPolicy_FiltersOnlyOutOfRadiusOnSiteGigs(t *testing.T) {
	svc := &FeedService{}
	viewerLoc := &models.Location{Latitude: 12.9716, Longitude: 77.5946}
	candidates := []models.FeedContent{
		{
			ContentID:   "onsite-near",
			Location:    &models.Location{Latitude: 12.9720, Longitude: 77.5946},
			GigSummary:  &models.GigSummary{GigType: gigTypeOnsite},
			DistanceKm:  1,
			ContentType: "gig_post",
		},
		{
			ContentID:   "onsite-far",
			Location:    &models.Location{Latitude: 13.2716, Longitude: 77.5946},
			GigSummary:  &models.GigSummary{GigType: gigTypeOnsite},
			DistanceKm:  33,
			ContentType: "gig_post",
		},
		{
			ContentID:   "remote",
			GigSummary:  &models.GigSummary{GigType: gigTypeRemote},
			ContentType: "gig_post",
		},
		{
			ContentID:   "hybrid",
			GigSummary:  &models.GigSummary{GigType: gigTypeHybrid},
			ContentType: "gig_post",
		},
		{
			ContentID:   "normal",
			ContentType: "video_post",
		},
	}

	filtered := svc.applyGigRadiusPolicy(candidates, models.FeedDiscoverySettings{
		ShowOnlyNearbyGigs: true,
		GigRadiusKm:        25,
	}, viewerLoc)

	if len(filtered) != 4 {
		t.Fatalf("expected 4 items after filtering, got %d", len(filtered))
	}
	for _, item := range filtered {
		if item.ContentID == "onsite-far" {
			t.Fatal("expected out-of-radius on-site gig to be filtered")
		}
	}
}

func TestApplyGigRadiusPolicy_SuppressesOnSiteWithoutFreshViewerLocation(t *testing.T) {
	svc := &FeedService{}
	candidates := []models.FeedContent{
		{ContentID: "onsite", GigSummary: &models.GigSummary{GigType: gigTypeOnsite}},
		{ContentID: "remote", GigSummary: &models.GigSummary{GigType: gigTypeRemote}},
		{ContentID: "normal"},
	}

	filtered := svc.applyGigRadiusPolicy(candidates, models.FeedDiscoverySettings{
		ShowOnlyNearbyGigs: true,
		GigRadiusKm:        25,
	}, nil)

	if len(filtered) != 2 {
		t.Fatalf("expected on-site gig suppression without fresh location, got %d items", len(filtered))
	}
	for _, item := range filtered {
		if item.ContentID == "onsite" {
			t.Fatal("expected on-site gig to be suppressed without fresh viewer location")
		}
	}
}

func TestFeedVariants_DifferBySettingsAndFreshLocationBucket(t *testing.T) {
	defaultSettings := defaultFeedDiscoverySettings()
	nearbySettings := models.FeedDiscoverySettings{ShowOnlyNearbyGigs: true, GigRadiusKm: 25}
	storedLocA := &ResolvedViewerLocation{
		Location:        &models.Location{Latitude: 12.9716, Longitude: 77.5946},
		Source:          viewerLocationSourceStored,
		FreshForRanking: true,
	}
	storedLocB := &ResolvedViewerLocation{
		Location:        &models.Location{Latitude: 13.9716, Longitude: 77.5946},
		Source:          viewerLocationSourceStored,
		FreshForRanking: true,
	}
	ipLocSameBucket := &ResolvedViewerLocation{
		Location:        &models.Location{Latitude: 12.9716, Longitude: 77.5946},
		Source:          viewerLocationSourceIP,
		FreshForRanking: true,
	}

	base := feedVariantFYP(false, defaultSettings, nil)
	withSettings := feedVariantFYP(false, nearbySettings, nil)
	withLocation := feedVariantFYP(false, nearbySettings, storedLocA)
	withDifferentLocation := feedVariantFYP(false, nearbySettings, storedLocB)
	withIPLocation := feedVariantFYP(false, nearbySettings, ipLocSameBucket)

	if base == withSettings {
		t.Fatal("expected feed variant to change when discovery settings change")
	}
	if withSettings == withLocation {
		t.Fatal("expected feed variant to change when a fresh location bucket is present")
	}
	if withLocation == withDifferentLocation {
		t.Fatal("expected feed variant to change when the fresh location bucket changes")
	}
	if withLocation == withIPLocation {
		t.Fatal("expected GPS and IP-ranked variants not to collide")
	}
}

func TestNormalizeFeedDiscoverySettingsUsesCurrentRadiusRange(t *testing.T) {
	defaultSettings := normalizeFeedDiscoverySettings(models.FeedDiscoverySettings{})
	if defaultSettings.GigRadiusKm != defaultGigRadiusKm {
		t.Fatalf("expected empty radius to default to %d, got %d", defaultGigRadiusKm, defaultSettings.GigRadiusKm)
	}

	legacySettings := normalizeFeedDiscoverySettings(models.FeedDiscoverySettings{
		ShowOnlyNearbyGigs: true,
		GigRadiusKm:        125,
	})
	if legacySettings.GigRadiusKm != 50 {
		t.Fatalf("expected legacy radius to normalize to 50, got %d", legacySettings.GigRadiusKm)
	}
}

func TestCoarseIPLocationDoesNotPopulatePreciseDistanceOrStrictNearbyFilter(t *testing.T) {
	svc := &FeedService{}
	resolved := &ResolvedViewerLocation{
		Location:        &models.Location{Latitude: 12.9716, Longitude: 77.5946},
		Source:          viewerLocationSourceIP,
		FreshForRanking: true,
	}
	settings := models.FeedDiscoverySettings{
		ShowOnlyNearbyGigs: true,
		GigRadiusKm:        25,
	}
	candidates := []models.FeedContent{
		{
			ContentID:   "onsite-far",
			Location:    &models.Location{Latitude: 13.2716, Longitude: 77.5946},
			GigSummary:  &models.GigSummary{GigType: gigTypeOnsite},
			DistanceKm:  33,
			ContentType: "gig_post",
		},
		{
			ContentID:   "remote",
			GigSummary:  &models.GigSummary{GigType: gigTypeRemote},
			ContentType: "gig_post",
		},
	}

	filtered := svc.applyGigRadiusPolicy(candidates, locationPolicySettings(settings, resolved), freshRankingLocation(resolved))
	if len(filtered) != 2 {
		t.Fatalf("expected IP coarse location not to enforce nearby-only filtering, got %d items", len(filtered))
	}
	if preciseFreshRankingLocation(resolved) != nil {
		t.Fatal("expected IP coarse location not to be treated as precise viewer GPS")
	}
	svc.applyViewerDistances(filtered, preciseFreshRankingLocation(resolved))
	for _, item := range filtered {
		if item.DistanceKm != 0 {
			t.Fatalf("expected IP coarse location not to populate exact distance badges, got %f", item.DistanceKm)
		}
	}
}

func TestPassiveRankLocationScoresWithoutPublicLocationOrDistance(t *testing.T) {
	svc := &FeedService{config: &config.FeedSettings{LocationWeight: 1}}
	viewerLoc := &models.Location{Latitude: 12.9716, Longitude: 77.5946}
	now := time.Now()
	candidates := []models.FeedContent{
		{
			ContentID:    "passive-ranked",
			ContentType:  "video_post",
			RankLocation: &models.Location{Latitude: 12.9716, Longitude: 77.5946},
			CreatedAt:    now,
			FeedReason:   &models.FeedReason{Scores: map[string]float64{}},
		},
		{
			ContentID:   "no-location",
			ContentType: "video_post",
			CreatedAt:   now,
			FeedReason:  &models.FeedReason{Scores: map[string]float64{}},
		},
	}

	ranked := svc.rankFeedItems(context.Background(), candidates, uuid.New(), viewerLoc, nil)
	if ranked[0].ContentID != "passive-ranked" {
		t.Fatalf("expected passive rank geo to improve ranking, got first item %q", ranked[0].ContentID)
	}
	if ranked[0].Location != nil {
		t.Fatalf("expected passive rank geo not to populate public location, got %+v", ranked[0].Location)
	}
	if ranked[0].DistanceKm != 0 {
		t.Fatalf("expected passive rank geo not to populate exact distance, got %f", ranked[0].DistanceKm)
	}
}

func TestDiscoverNoticeForCoarseIPLocationEncouragesPreciseLocation(t *testing.T) {
	notice := discoverNoticeForContext(
		defaultFeedDiscoverySettings(),
		&ResolvedViewerLocation{
			Location:        &models.Location{Latitude: 12.9716, Longitude: 77.5946},
			Source:          viewerLocationSourceIP,
			FreshForRanking: true,
		},
		false,
	)

	if notice == nil {
		t.Fatal("expected IP coarse location notice")
	}
	if notice.Type != models.DiscoverNoticeLocationStale {
		t.Fatalf("expected stale-location proto-compatible notice type, got %q", notice.Type)
	}
	if notice.Title != "Precise location improves nearby results" {
		t.Fatalf("unexpected notice title: %q", notice.Title)
	}
}
