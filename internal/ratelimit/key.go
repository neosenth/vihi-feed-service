package ratelimit

import "strings"

func SanitizeKeyComponent(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return "unknown"
	}
	value = strings.TrimPrefix(value, "/")
	value = strings.NewReplacer("/", ":", ".", "_", " ", "_").Replace(value)
	if len(value) > 96 {
		return value[:96]
	}
	return value
}
