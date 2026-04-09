package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"git.xsenth.com/neosenth/vihi-feed-service/internal/models"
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
			GigSummary:  &models.GigSummary{GigType: gigTypeOnSite},
			DistanceKm:  1,
			ContentType: "gig_post",
		},
		{
			ContentID:   "onsite-far",
			Location:    &models.Location{Latitude: 13.2716, Longitude: 77.5946},
			GigSummary:  &models.GigSummary{GigType: gigTypeOnSite},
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
		{ContentID: "onsite", GigSummary: &models.GigSummary{GigType: gigTypeOnSite}},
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
	nearbySettings := models.FeedDiscoverySettings{ShowOnlyNearbyGigs: true, GigRadiusKm: 125}
	storedLocA := &ResolvedViewerLocation{
		Location:        &models.Location{Latitude: 12.9716, Longitude: 77.5946},
		FreshForRanking: true,
	}
	storedLocB := &ResolvedViewerLocation{
		Location:        &models.Location{Latitude: 13.9716, Longitude: 77.5946},
		FreshForRanking: true,
	}

	base := feedVariantFYP(false, defaultSettings, nil)
	withSettings := feedVariantFYP(false, nearbySettings, nil)
	withLocation := feedVariantFYP(false, nearbySettings, storedLocA)
	withDifferentLocation := feedVariantFYP(false, nearbySettings, storedLocB)

	if base == withSettings {
		t.Fatal("expected feed variant to change when discovery settings change")
	}
	if withSettings == withLocation {
		t.Fatal("expected feed variant to change when a fresh location bucket is present")
	}
	if withLocation == withDifferentLocation {
		t.Fatal("expected feed variant to change when the fresh location bucket changes")
	}
}
