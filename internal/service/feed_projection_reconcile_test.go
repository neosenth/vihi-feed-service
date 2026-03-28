package service

import (
	"testing"

	"github.com/google/uuid"
)

func TestMergeProjectionContentIDsDeduplicatesAndPreservesOrder(t *testing.T) {
	id1 := uuid.New()
	id2 := uuid.New()
	id3 := uuid.New()

	got := mergeProjectionContentIDs(10,
		[]uuid.UUID{id1, id2, uuid.Nil},
		[]uuid.UUID{id2, id3},
		[]uuid.UUID{id1},
	)

	want := []uuid.UUID{id1, id2, id3}
	if len(got) != len(want) {
		t.Fatalf("expected %d ids, got %d", len(want), len(got))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("expected id %d to be %s, got %s", i, want[i], got[i])
		}
	}
}

func TestMergeProjectionContentIDsHonorsLimit(t *testing.T) {
	id1 := uuid.New()
	id2 := uuid.New()
	id3 := uuid.New()

	got := mergeProjectionContentIDs(2,
		[]uuid.UUID{id1, id2},
		[]uuid.UUID{id3},
	)

	if len(got) != 2 {
		t.Fatalf("expected 2 ids, got %d", len(got))
	}
	if got[0] != id1 || got[1] != id2 {
		t.Fatalf("expected first two ids to be preserved, got %v", got)
	}
}
