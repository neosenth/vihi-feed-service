package service

import (
	"testing"

	"git.xsenth.com/neosenth/vihi-feed-service/internal/models"
)

func TestFilterPlayablePublicFeedContents_RemovesHiddenAndUnplayableItems(t *testing.T) {
	items := []models.FeedContent{
		{
			ContentID:       "public-playable",
			VisibilityState: "public",
			HeroMediaSummary: &models.HeroMediaSummary{
				HlsUrl: "https://cdn.example.com/a.m3u8",
			},
		},
		{
			ContentID:       "private-item",
			VisibilityState: "private",
			HeroMediaSummary: &models.HeroMediaSummary{
				HlsUrl: "https://cdn.example.com/b.m3u8",
			},
		},
		{
			ContentID:       "missing-playback",
			VisibilityState: "public",
			HeroMediaSummary: &models.HeroMediaSummary{
				HlsUrl: "",
			},
		},
		{
			ContentID:       "no-media",
			VisibilityState: "public",
		},
	}

	got := filterPlayablePublicFeedContents(items)
	if len(got) != 1 {
		t.Fatalf("expected 1 playable public item, got %d", len(got))
	}
	if got[0].ContentID != "public-playable" {
		t.Fatalf("expected public playable item to remain, got %q", got[0].ContentID)
	}
}
