package service

import (
	"strings"
)

// FuzzyMatcher handles typo correction and fuzzy matching
type FuzzyMatcher struct {
	commonTypos map[string]string
	minLength   int
}

// NewFuzzyMatcher creates a new fuzzy matcher
func NewFuzzyMatcher() *FuzzyMatcher {
	return &FuzzyMatcher{
		commonTypos: buildCommonTypos(),
		minLength:   3, // Only correct queries of at least 3 characters
	}
}

// CorrectQuery attempts to correct common typos in the query
func (f *FuzzyMatcher) CorrectQuery(query string) string {
	if len(query) < f.minLength {
		return query
	}

	queryLower := strings.ToLower(strings.TrimSpace(query))

	// Check for exact typo matches
	if corrected, ok := f.commonTypos[queryLower]; ok {
		return corrected
	}

	// Check for typos in individual words
	words := strings.Fields(queryLower)
	correctedWords := make([]string, 0, len(words))
	for _, word := range words {
		if len(word) < f.minLength {
			correctedWords = append(correctedWords, word)
			continue
		}
		if corrected, ok := f.commonTypos[word]; ok {
			correctedWords = append(correctedWords, corrected)
		} else {
			correctedWords = append(correctedWords, word)
		}
	}

	return strings.Join(correctedWords, " ")
}

// buildCommonTypos builds a map of common typos to corrections
func buildCommonTypos() map[string]string {
	return map[string]string{
		// Common single character typos
		"fahsion":     "fashion",
		"fashon":      "fashion",
		"fashoin":     "fashion",
		"beauty":      "beauty",
		"beuty":       "beauty",
		"beauti":      "beauty",
		"travel":      "travel",
		"travle":      "travel",
		"traval":      "travel",
		"food":        "food",
		"fod":         "food",
		"fodd":        "food",
		"fitness":     "fitness",
		"fitnes":      "fitness",
		"fitnss":      "fitness",
		"music":       "music",
		"musc":        "music",
		"musik":       "music",
		"dance":       "dance",
		"danc":        "dance",
		"dnce":        "dance",
		"comedy":      "comedy",
		"comdy":       "comedy",
		"comdey":      "comedy",
		"gaming":      "gaming",
		"gamng":       "gaming",
		"gamin":       "gaming",
		"sports":      "sports",
		"sprts":       "sports",
		"sport":       "sports",
		"cooking":     "cooking",
		"cokking":     "cooking",
		"cookng":      "cooking",
		"art":         "art",
		"arts":        "art",
		"photography": "photography",
		"photograpy":  "photography",
		"photograhy":  "photography",
		"nature":      "nature",
		"natre":       "nature",
		"animals":     "animals",
		"anmals":      "animals",
		"pets":        "pets",
		"pet":         "pets",
		"tech":        "tech",
		"technology":  "technology",
		"technolgy":   "technology",
		"education":   "education",
		"educaton":    "education",
		"lifestyle":   "lifestyle",
		"lifestyl":    "lifestyle",
		"motivation":  "motivation",
		"motivaton":   "motivation",
		"inspiration": "inspiration",
		"inspiraton":  "inspiration",
	}
}

// CalculateSimilarity calculates Levenshtein distance similarity between two strings
// Returns a value between 0 and 1, where 1 is identical
func CalculateSimilarity(s1, s2 string) float64 {
	s1 = strings.ToLower(s1)
	s2 = strings.ToLower(s2)

	if s1 == s2 {
		return 1.0
	}

	len1, len2 := len(s1), len(s2)
	if len1 == 0 {
		return 0.0
	}
	if len2 == 0 {
		return 0.0
	}

	// Create matrix for dynamic programming
	matrix := make([][]int, len1+1)
	for i := range matrix {
		matrix[i] = make([]int, len2+1)
	}

	// Initialize first row and column
	for i := 0; i <= len1; i++ {
		matrix[i][0] = i
	}
	for j := 0; j <= len2; j++ {
		matrix[0][j] = j
	}

	// Fill matrix
	for i := 1; i <= len1; i++ {
		for j := 1; j <= len2; j++ {
			cost := 0
			if s1[i-1] != s2[j-1] {
				cost = 1
			}

			matrix[i][j] = min(
				matrix[i-1][j]+1,      // deletion
				matrix[i][j-1]+1,      // insertion
				matrix[i-1][j-1]+cost, // substitution
			)
		}
	}

	distance := matrix[len1][len2]
	maxLen := len1
	if len2 > maxLen {
		maxLen = len2
	}

	if maxLen == 0 {
		return 1.0
	}

	similarity := 1.0 - float64(distance)/float64(maxLen)
	return similarity
}

func min(a, b, c int) int {
	if a < b {
		if a < c {
			return a
		}
		return c
	}
	if b < c {
		return b
	}
	return c
}
