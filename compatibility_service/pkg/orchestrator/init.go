// SPDX-License-Identifier: Apache-2.0

package orchestrator

import (
	"context"
	"fmt"

	"google.golang.org/grpc/metadata"
)

// The signed proposal owns the init intent. Legacy metadata may assert the
// same value, but cannot override it at either the initiating or remote node.
func validateInitMetadata(ctx context.Context, isInit bool) error {
	for _, value := range metadata.ValueFromIncomingContext(ctx, GRPCInitMetadata) {
		if value != "true" && value != "false" {
			return fmt.Errorf("invalid is-init metadata %q", value)
		}
		if (value == "true") != isInit {
			return fmt.Errorf("is-init metadata conflicts with the signed proposal")
		}
	}
	return nil
}
