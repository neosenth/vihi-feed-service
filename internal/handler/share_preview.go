package handler

import (
	"encoding/json"
	"net/http"
	"strings"

	"github.com/google/uuid"

	"git.xsenth.com/neosenth/vihi-feed-service/internal/service"
)

const sharePreviewPathPrefix = "/internal/share-preview/"

// SharePreviewHandler returns an HTTP handler for GET /internal/share-preview/:videoId (internal; no auth).
// Used by share-link-service to get aggregated share-preview (thumbnail, caption, creator, counts).
func SharePreviewHandler(svc *service.FeedService) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if !strings.HasPrefix(r.URL.Path, sharePreviewPathPrefix) {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		videoIDStr := strings.TrimPrefix(r.URL.Path, sharePreviewPathPrefix)
		videoIDStr = strings.Trim(videoIDStr, "/")
		if videoIDStr == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		videoID, err := uuid.Parse(videoIDStr)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		preview, err := svc.GetSharePreview(r.Context(), videoID)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		if preview == nil {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"thumbnail_url":      preview.ThumbnailURL,
			"caption":            preview.Caption,
			"creator_name":       preview.CreatorName,
			"creator_avatar_url": preview.CreatorAvatarURL,
			"app_deep_link":      preview.AppDeepLink,
			"like_count":         preview.LikeCount,
			"comment_count":      preview.CommentCount,
			"share_count":        preview.ShareCount,
		})
	}
}
