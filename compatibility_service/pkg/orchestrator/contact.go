// SPDX-License-Identifier: Apache-2.0

package orchestrator

import (
	"context"
	"errors"
	"fmt"

	"github.com/hyperledger/fabric-protos-go-apiv2/peer"
	"github.com/hyperledger/fabric-x-common/protoutil"
	sdk "github.com/hyperledger/fabric-x-sdk"
	"github.com/hyperledger/fabric-x-sdk/network"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// OrchestratorContact is the runtime client for one remote organization
// orchestrator, used for remote execution and endorsement.
type OrchestratorContact struct {
	mspID   string
	address string
	peer    *network.Peer
	logger  sdk.Logger
}

func newOrchestratorContacts(configs []RemoteOrchestratorConfig, logger sdk.Logger) (map[string]*OrchestratorContact, error) {
	contacts := make(map[string]*OrchestratorContact, len(configs))
	for _, cfg := range configs {
		contact, err := newOrchestratorContact(cfg, logger)
		if err != nil {
			closeOrchestratorContacts(contacts) //nolint:errcheck
			return nil, err
		}
		if _, exists := contacts[contact.MSPID()]; exists {
			contact.Close()                     //nolint:errcheck
			closeOrchestratorContacts(contacts) //nolint:errcheck
			return nil, fmt.Errorf("duplicate remote orchestrator msp-id %q", contact.MSPID())
		}
		contacts[contact.MSPID()] = contact
	}
	return contacts, nil
}

func newOrchestratorContactCandidates(configs []RemoteOrchestratorConfig, logger sdk.Logger) (map[string][]*OrchestratorContact, error) {
	contacts := make(map[string][]*OrchestratorContact, len(configs))
	for _, cfg := range configs {
		contact, err := newOrchestratorContact(cfg, logger)
		if err != nil {
			closeOrchestratorContactCandidates(contacts) //nolint:errcheck
			return nil, err
		}
		contacts[contact.MSPID()] = append(contacts[contact.MSPID()], contact)
	}
	return contacts, nil
}

func newOrchestratorContact(cfg RemoteOrchestratorConfig, logger sdk.Logger) (*OrchestratorContact, error) {
	remotePeer, err := network.NewPeer(cfg.ToPeerConf())
	if err != nil {
		return nil, fmt.Errorf("remote orchestrator %s: %w", cfg.MSPID, err)
	}
	if logger == nil {
		logger = sdk.NoOpLogger{}
	}
	return &OrchestratorContact{
		mspID:   cfg.MSPID,
		address: cfg.Address(),
		peer:    remotePeer,
		logger:  logger,
	}, nil
}

func (c *OrchestratorContact) MSPID() string {
	if c == nil {
		return ""
	}
	return c.mspID
}

func (c *OrchestratorContact) Address() string {
	if c == nil {
		return ""
	}
	return c.address
}

func (c *OrchestratorContact) EndorseOnly(ctx context.Context, req InvocationRequest) (helperExecutionResult, error) {
	if c == nil || c.peer == nil {
		return helperExecutionResult{}, errors.New("remote orchestrator contact is not configured")
	}
	prop := req.ClientSignedProposal
	if prop == nil {
		return helperExecutionResult{}, errors.New("remote orchestrator endorsement requires the original signed proposal")
	}
	proposal, err := protoutil.UnmarshalProposal(prop.ProposalBytes)
	if err != nil {
		return helperExecutionResult{}, fmt.Errorf("unmarshal remote proposal: %w", err)
	}
	txID, err := txIDFromProposal(proposal)
	if err != nil {
		return helperExecutionResult{}, err
	}

	c.logger.Infof("tx=%s requesting remote orchestrator msp=%s endpoint=%s namespace=%s chaincode=%s:%s",
		txID, c.MSPID(), c.Address(), req.Namespace, req.ChaincodeName, req.ChaincodeVersion)
	ctx = metadata.AppendToOutgoingContext(
		ctx,
		GRPCOperationMetadata, GRPCOperationEndorse,
		GRPCNamespaceMetadata, req.Namespace,
	)
	var header metadata.MD
	var trailer metadata.MD
	resp, err := peer.NewEndorserClient(c.peer.Connection()).ProcessProposal(ctx, prop, grpc.Header(&header), grpc.Trailer(&trailer))
	if err != nil {
		return helperExecutionResult{}, fmt.Errorf("remote orchestrator %s endorsement: %w", c.MSPID(), err)
	}
	if resp == nil || resp.Response == nil {
		return helperExecutionResult{}, fmt.Errorf("remote orchestrator %s returned no proposal response", c.MSPID())
	}
	binding, err := lifecycleBindingFromMetadata(header)
	if err != nil {
		c.logger.Warnf("remote orchestrator msp=%s lifecycle binding metadata ignored: %s", c.MSPID(), err)
	}
	if binding == nil {
		binding, err = lifecycleBindingFromMetadata(trailer)
		if err != nil {
			c.logger.Warnf("remote orchestrator msp=%s lifecycle binding trailer ignored: %s", c.MSPID(), err)
		}
	}
	if binding != nil && binding.MSPID == "" {
		binding.MSPID = c.MSPID()
	}
	c.logger.Infof("tx=%s remote orchestrator msp=%s response status=%d tx_payload_bytes=%d endorsement_present=%t",
		txID, c.MSPID(), resp.Response.Status, len(resp.Payload), resp.Endorsement != nil)

	return helperExecutionResult{
		Endorsement: sdk.Endorsement{
			Proposal:  proposal,
			Responses: []*peer.ProposalResponse{resp},
		},
		TxID:     txID,
		Response: resp.Response,
		Binding:  binding,
	}, nil
}

func (c *OrchestratorContact) Close() error {
	if c == nil || c.peer == nil {
		return nil
	}
	return c.peer.Close()
}

func closeOrchestratorContacts(contacts map[string]*OrchestratorContact) error {
	var errs []error
	for _, contact := range contacts {
		errs = append(errs, contact.Close())
	}
	return errors.Join(errs...)
}

func closeOrchestratorContactCandidates(contacts map[string][]*OrchestratorContact) error {
	var errs []error
	for _, candidates := range contacts {
		for _, contact := range candidates {
			errs = append(errs, contact.Close())
		}
	}
	return errors.Join(errs...)
}
