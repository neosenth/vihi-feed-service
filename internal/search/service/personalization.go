package service

import (
	"context"
	"sort"

	"git.xsenth.com/neosenth/vihi-feed-service/internal/search/client"

	searchv1 "git.xsenth.com/neosenth/vihi-gen-go/search/v1"
)

// Personalizer handles personalized ranking of search results
type Personalizer struct {
	userClient        *client.UserClient
	interactionClient *client.InteractionClient
	preferencesCache  map[string]*UserPreferences // Simple in-memory cache
}

// NewPersonalizer creates a new personalizer
func NewPersonalizer(userClient *client.UserClient, interactionClient *client.InteractionClient) *Personalizer {
	return &Personalizer{
		userClient:        userClient,
		interactionClient: interactionClient,
		preferencesCache:  make(map[string]*UserPreferences),
	}
}

// PersonalizeResults applies personalization to search results
func (p *Personalizer) PersonalizeResults(
	ctx context.Context,
	userID string,
	results []*searchv1.SearchResult,
	query string,
) []*searchv1.SearchResult {
	if len(results) == 0 {
		return results
	}

	// Create a copy to avoid modifying the original
	personalized := make([]*searchv1.SearchResult, len(results))
	copy(personalized, results)

	// Apply personalization boosts
	for i, result := range personalized {
		boost := p.calculatePersonalizationBoost(ctx, userID, result, query)
		result.RelevanceScore += boost
		personalized[i] = result
	}

	// Re-sort by updated relevance score
	sort.Slice(personalized, func(i, j int) bool {
		return personalized[i].RelevanceScore > personalized[j].RelevanceScore
	})

	return personalized
}

// calculatePersonalizationBoost calculates a boost score based on user preferences
func (p *Personalizer) calculatePersonalizationBoost(
	ctx context.Context,
	userID string,
	result *searchv1.SearchResult,
	query string,
) float64 {
	boost := 0.0

	switch result.Type {
	case searchv1.SearchType_SEARCH_TYPE_USERS:
		boost = p.boostUserResult(ctx, userID, result)
	case searchv1.SearchType_SEARCH_TYPE_CONTENT:
		boost = p.boostContentResult(ctx, userID, result)
	case searchv1.SearchType_SEARCH_TYPE_HASHTAGS:
		boost = p.boostHashtagResult(ctx, userID, result)
	}

	return boost
}

// boostUserResult applies personalization boost to user results
func (p *Personalizer) boostUserResult(
	ctx context.Context,
	userID string,
	result *searchv1.SearchResult,
) float64 {
	boost := 0.0

	user := result.GetUser()
	if user == nil {
		return boost
	}

	// Boost if this is the user themselves (shouldn't happen in search, but just in case)
	if user.Id == userID {
		boost += 100.0
		return boost
	}

	// Get user preferences
	prefs, err := p.GetUserPreferences(ctx, userID)
	if err != nil {
		return boost // Return basic boost if preferences unavailable
	}

	// Boost if user follows this user (from preferred creators)
	for _, creatorID := range prefs.PreferredCreators {
		if creatorID == user.Id {
			boost += 15.0 // Significant boost for followed users
			break
		}
	}

	// Boost verified users
	// Note: verified field not yet in proto, but we can check follower_count as proxy
	if user.FollowerCount > 10000 {
		boost += 5.0 // Boost popular/verified users
	}

	// Boost users with high follower count (popular users)
	if user.FollowerCount > 1000 {
		boost += 3.0
	} else if user.FollowerCount > 100 {
		boost += 1.0
	}

	return boost
}

// boostContentResult applies personalization boost to content results.
func (p *Personalizer) boostContentResult(
	ctx context.Context,
	userID string,
	result *searchv1.SearchResult,
) float64 {
	boost := 0.0

	content := result.GetContent()
	if content == nil {
		return boost
	}

	// Get user preferences
	prefs, err := p.GetUserPreferences(ctx, userID)
	if err != nil {
		// Fallback to basic boosts if preferences unavailable
		return p.boostContentResultBasic(content)
	}

	// Boost if user follows the creator
	for _, creatorID := range prefs.PreferredCreators {
		if creatorID == content.UserId {
			boost += 20.0 // Significant boost for followed creators
			break
		}
	}

	// Boost if user has liked this content item
	for _, likedContentID := range prefs.LikedContentIDs {
		if likedContentID == content.ContentId {
			boost += 25.0 // High boost for liked content
			break
		}
	}

	// Boost if user has bookmarked this content item
	for _, bookmarkedContentID := range prefs.BookmarkedContentIDs {
		if bookmarkedContentID == content.ContentId {
			boost += 15.0 // High boost for bookmarked content
			break
		}
	}

	// Boost based on engagement (likes, views)
	if content.LikeCount > 1000 {
		boost += 3.0
	} else if content.LikeCount > 100 {
		boost += 1.5
	}

	if content.ViewCount > 10000 {
		boost += 2.0
	} else if content.ViewCount > 1000 {
		boost += 1.0
	}

	return boost
}

// boostContentResultBasic provides basic boosts when preferences are unavailable.
func (p *Personalizer) boostContentResultBasic(content *searchv1.ContentResult) float64 {
	boost := 0.0

	if content.CreatorUsername != "" {
		boost += 2.0
	}

	if content.LikeCount > 1000 {
		boost += 3.0
	} else if content.LikeCount > 100 {
		boost += 1.5
	}

	if content.ViewCount > 10000 {
		boost += 2.0
	} else if content.ViewCount > 1000 {
		boost += 1.0
	}

	return boost
}

// boostHashtagResult applies personalization boost to hashtag results
func (p *Personalizer) boostHashtagResult(
	ctx context.Context,
	userID string,
	result *searchv1.SearchResult,
) float64 {
	boost := 0.0

	hashtag := result.GetHashtag()
	if hashtag == nil {
		return boost
	}

	// Get user preferences
	prefs, err := p.GetUserPreferences(ctx, userID)
	if err != nil {
		// Fallback to basic boosts
		return p.boostHashtagResultBasic(hashtag)
	}

	// Boost if hashtag is in user's preferred hashtags
	for _, preferredHashtag := range prefs.PreferredHashtags {
		if preferredHashtag == hashtag.Name {
			boost += 15.0 // Significant boost for preferred hashtags
			break
		}
	}

	// Also check liked hashtags (from engagement profile)
	for _, likedHashtag := range prefs.LikedHashtags {
		if likedHashtag == hashtag.Name {
			boost += 10.0 // Boost for hashtags user has engaged with
			break
		}
	}

	// Boost popular hashtags (they're more likely to be relevant)
	if hashtag.UseCount > 10000 {
		boost += 5.0
	} else if hashtag.UseCount > 1000 {
		boost += 2.0
	} else if hashtag.UseCount > 100 {
		boost += 1.0
	}

	return boost
}

// boostHashtagResultBasic provides basic boosts when preferences are unavailable
func (p *Personalizer) boostHashtagResultBasic(hashtag *searchv1.HashtagResult) float64 {
	boost := 0.0

	if hashtag.UseCount > 10000 {
		boost += 5.0
	} else if hashtag.UseCount > 1000 {
		boost += 2.0
	} else if hashtag.UseCount > 100 {
		boost += 1.0
	}

	return boost
}

// GetUserPreferences retrieves user preferences for personalization from interaction-service
func (p *Personalizer) GetUserPreferences(ctx context.Context, userID string) (*UserPreferences, error) {
	// Check cache first (simple in-memory cache - in production, use Redis)
	if cached, ok := p.preferencesCache[userID]; ok {
		return cached, nil
	}

	// If no interaction client, return empty preferences
	if p.interactionClient == nil {
		return &UserPreferences{}, nil
	}

	prefs := &UserPreferences{
		FollowedUserIDs:      []string{},
		LikedHashtags:        []string{},
		LikedContentIDs:      []string{},
		BookmarkedContentIDs: []string{},
		InterestedTopics:     []string{},
	}

	// Get engagement profile (preferred hashtags, sounds, creators)
	profile, err := p.interactionClient.GetUserEngagementProfile(ctx, userID)
	if err == nil {
		prefs.PreferredHashtags = profile.PreferredHashtags
		prefs.LikedHashtags = profile.PreferredHashtags // Same as preferred hashtags
		prefs.PreferredCreators = profile.PreferredCreators
		prefs.FollowedUserIDs = profile.PreferredCreators // Preferred creators are followed users
		prefs.ContentPreferences = make([]client.ContentPreference, len(profile.ContentPreferences))
		// Extract topics from content preferences if available
		for i, cp := range profile.ContentPreferences {
			prefs.ContentPreferences[i] = client.ContentPreference{
				Category:      cp.Category,
				AffinityScore: cp.AffinityScore,
			}
			prefs.InterestedTopics = append(prefs.InterestedTopics, cp.Category)
		}
	}

	// Get liked content (for similarity matching)
	likedContentIDs, err := p.interactionClient.GetUserLikedContentIDs(ctx, userID, 100)
	if err == nil {
		prefs.LikedContentIDs = likedContentIDs
	}

	// Get bookmarked content (for similarity matching)
	// Note: This requires authentication context - may fail if not authenticated
	bookmarks, err := p.interactionClient.GetUserBookmarkedContentIDs(ctx, userID, 100)
	if err == nil {
		prefs.BookmarkedContentIDs = bookmarks
	}

	// Cache preferences (simple cache - in production, use Redis with TTL)
	p.preferencesCache[userID] = prefs

	return prefs, nil
}

// UserPreferences represents user preferences for personalization
type UserPreferences struct {
	FollowedUserIDs      []string                   // Preferred creators (from engagement profile)
	LikedHashtags        []string                   // Hashtags from engagement profile
	LikedContentIDs      []string                   // Content IDs user has liked
	BookmarkedContentIDs []string                   // Content IDs user has bookmarked
	PreferredHashtags    []string                   // Preferred hashtags from engagement profile
	PreferredCreators    []string                   // Preferred creators from engagement profile
	InterestedTopics     []string                   // Topics/categories from content preferences
	ContentPreferences   []client.ContentPreference // Full content preferences
}
