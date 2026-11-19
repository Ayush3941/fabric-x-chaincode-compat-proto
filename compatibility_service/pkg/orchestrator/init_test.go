// SPDX-License-Identifier: Apache-2.0

package orchestrator

import (
	"google.golang.org/grpc/metadata"
	"testing"
)

func TestInitMetadataCannotOverrideSignedIntent(t *testing.T) {
	for _, tc := range []struct {
		value  string
		signed bool
		valid  bool
	}{{"true", true, true}, {"false", false, true}, {"true", false, false}, {"false", true, false}, {"invalid", false, false}} {
		ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(GRPCInitMetadata, tc.value))
		if err := validateInitMetadata(ctx, tc.signed); (err == nil) != tc.valid {
			t.Fatalf("metadata=%s signed=%t: %v", tc.value, tc.signed, err)
		}
	}
	if err := validateInitMetadata(t.Context(), true); err != nil {
		t.Fatal(err)
	}
}
