// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"context"
	"math"
	"testing"
)

func TestValidateNextSequence(t *testing.T) {
	first := ChaincodeDefinition{Name: "sample", Version: "1.0", Sequence: 1}
	if err := ValidateNextSequence(nil, first); err != nil {
		t.Fatal(err)
	}
	next := first
	next.Version = "2.0"
	next.Sequence = 2
	if err := ValidateNextSequence(&first, next); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []ChaincodeDefinition{{Name: "sample", Version: "2.0", Sequence: 1}, {Name: "sample", Version: "2.0", Sequence: 3}, {Name: "other", Version: "2.0", Sequence: 2}, {Name: "sample", Version: "", Sequence: 2}} {
		if err := ValidateNextSequence(&first, bad); err == nil {
			t.Fatalf("accepted %+v", bad)
		}
	}
	if err := ValidateNextSequence(nil, next); err == nil {
		t.Fatal("new deployment started at sequence 2")
	}
	exhausted := first
	exhausted.Sequence = math.MaxInt64
	if err := ValidateNextSequence(&exhausted, next); err == nil {
		t.Fatal("sequence overflow accepted")
	}
}

func TestStoreKeepsOnlyActiveDefinitionsAndRuntimeBindings(t *testing.T) {
	s, err := NewMemoryStore("channel")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	d := ChaincodeDefinition{Name: "sample", Version: "1.0", Sequence: 1}
	if err := s.ApplyCommitted(t.Context(), []ChaincodeDefinition{d}, 1); err != nil {
		t.Fatal(err)
	}
	c := ResolvedChaincodeConnection{MSPID: "org-0", Name: d.Name, Version: d.Version, Sequence: d.Sequence, Address: "localhost:9999"}
	if _, err := s.PutResolvedConnection(t.Context(), c); err != nil {
		t.Fatal(err)
	}
	for revision := int64(2); revision <= 20; revision++ {
		d.Sequence = revision
		d.Version = "new descriptive version"
		if err := s.ApplyCommitted(t.Context(), []ChaincodeDefinition{d}, uint64(revision)); err != nil {
			t.Fatal(err)
		}
		if _, ok, err := s.GetResolvedConnection(t.Context(), c.MSPID, d); err != nil || ok {
			t.Fatalf("stale runtime survived upgrade: %v", err)
		}
		c.Version, c.Sequence = d.Version, d.Sequence
		if _, err := s.PutResolvedConnection(t.Context(), c); err != nil {
			t.Fatal(err)
		}
	}
	all, err := s.ListCommitted(t.Context(), "", "")
	if err != nil || len(all) != 1 || all[0].Definition != d {
		t.Fatalf("active definitions: %+v %v", all, err)
	}
	if len(s.connections) != 1 || s.Watermark() != 20 {
		t.Fatal("cache grew with historical revisions")
	}
	stale := c
	stale.Sequence = 1
	if _, err := s.PutResolvedConnection(t.Context(), stale); err == nil {
		t.Fatal("accepted stale binding")
	}
}

func TestStoreSnapshotUpdateIsAtomic(t *testing.T) {
	s, _ := NewMemoryStore("channel")
	defer s.Close()
	current := ChaincodeDefinition{Name: "sample", Version: "1.0", Sequence: 1}
	if err := s.ApplyCommitted(t.Context(), []ChaincodeDefinition{current}, 1); err != nil {
		t.Fatal(err)
	}
	changed := current
	changed.Version = "different without sequence"
	other := ChaincodeDefinition{Name: "other", Version: "1.0", Sequence: 1}
	if err := s.ApplyCommitted(t.Context(), []ChaincodeDefinition{other, changed}, 2); err == nil {
		t.Fatal("accepted invalid snapshot")
	}
	if _, ok, _ := s.GetCommitted(t.Context(), other.Name); ok || s.Watermark() != 1 {
		t.Fatal("partially applied invalid snapshot")
	}
	if err := s.ApplyCommitted(t.Context(), nil, 0); err == nil {
		t.Fatal("accepted ledger rewind")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := s.ApplyCommitted(ctx, []ChaincodeDefinition{other}, 2); err == nil {
		t.Fatal("ignored cancellation")
	}
	_ = s.Close()
	if _, _, err := s.GetResolvedConnection(t.Context(), "org-0", current); err == nil {
		t.Fatal("closed store readable")
	}
}
