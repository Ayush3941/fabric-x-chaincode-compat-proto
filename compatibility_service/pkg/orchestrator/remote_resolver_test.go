// SPDX-License-Identifier: Apache-2.0

package orchestrator

import (
	"context"
	"testing"

	"compatibility_service/pkg/config"
)

func TestAdditionalLocalEndorsementSignerIsResolved(t *testing.T) {
	resolver, err := newStaticRemoteOrchestratorResolver([]RemoteOrchestratorConfig{
		{MSPID: "org-0", Endpoint: &config.Endpoint{Host: "127.0.0.1", Port: 9103}, TLS: config.TLSConfig{Mode: "none"}},
		{MSPID: "org-1", Endpoint: &config.Endpoint{Host: "127.0.0.1", Port: 9202}, TLS: config.TLSConfig{Mode: "none"}},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = resolver.Close() })
	contacts, found, err := resolver.Resolve(context.Background(), remoteOrchestratorResolveRequest{RequesterMSPID: "org-0", TargetMSPID: "org-0"})
	if err != nil || !found || len(contacts) != 1 {
		t.Fatalf("additional local endorsement signer not resolved: %v %v %v", contacts, found, err)
	}
}
