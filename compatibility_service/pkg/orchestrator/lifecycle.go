// SPDX-License-Identifier: Apache-2.0

package orchestrator

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"

	"compatibility_service/pkg/helper"
	"compatibility_service/pkg/lifecycle"
	"compatibility_service/pkg/shim"
	sdk "github.com/hyperledger/fabric-x-sdk"
	"github.com/hyperledger/fabric-x-sdk/endorsement"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type lifecycleExecutor struct {
	store             *lifecycle.Store
	localMSPID        string
	resolver          chaincodeConnectionResolver
	fallbackConnector *shim.Connector
	logger            sdk.Logger
}

func newLifecycleExecutor(store *lifecycle.Store, mspID string, resolver chaincodeConnectionResolver, fallback *shim.Connector, logger sdk.Logger) *lifecycleExecutor {
	if logger == nil {
		logger = sdk.NoOpLogger{}
	}
	return &lifecycleExecutor{store, mspID, resolver, fallback, logger}
}
func (e *lifecycleExecutor) Execute(ctx context.Context, execCtx *helper.ExecutionContext, inv endorsement.Invocation) (endorsement.ExecutionResult, helper.ExecutionMetadata, error) {
	connector := e.fallbackConnector
	if e.store != nil {
		name, version := lifecycleIdentityFromExecution(execCtx)
		committed, ok, err := e.resolveCommittedDefinition(ctx, name, version)
		if err != nil {
			return endorsement.ExecutionResult{}, helper.ExecutionMetadata{}, err
		}
		if !ok {
			return endorsement.ExecutionResult{}, helper.ExecutionMetadata{}, fmt.Errorf("chaincode %q has no committed deployment", name)
		}
		if sequence := string(execCtx.Decorations()["compat.chaincode_sequence"]); sequence != "" && (sequence != strconv.FormatInt(committed.Definition.Sequence, 10) || version != committed.Definition.Version) {
			return endorsement.ExecutionResult{}, helper.ExecutionMetadata{}, fmt.Errorf("chaincode definition changed before execution; retry the proposal")
		}
		conn, ok, err := e.resolveChaincodeConnection(ctx, committed.Definition)
		if err != nil {
			return endorsement.ExecutionResult{}, helper.ExecutionMetadata{}, err
		}
		if !ok {
			return endorsement.ExecutionResult{}, helper.ExecutionMetadata{}, fmt.Errorf("no chaincode connection resolved for local MSP %s chaincode %s:%s sequence %d", e.localMSPID, committed.Definition.Name, committed.Definition.Version, committed.Definition.Sequence)
		}
		if conn.TLSMode != "" && conn.TLSMode != "none" {
			return endorsement.ExecutionResult{}, helper.ExecutionMetadata{}, fmt.Errorf("chaincode connection uses unsupported tls mode %q", conn.TLSMode)
		}
		connector, err = shim.NewConnector(shim.Config{Endpoint: conn.Address})
		if err != nil {
			return endorsement.ExecutionResult{}, helper.ExecutionMetadata{}, err
		}
		connector.SetLogger(e.logger)
		e.logger.Infof("tx=%s deployed runtime name=%s version=%s sequence=%d endpoint=%s", inv.TxID, committed.Definition.Name, committed.Definition.Version, committed.Definition.Sequence, conn.Address)
	}
	if connector == nil {
		return endorsement.ExecutionResult{}, helper.ExecutionMetadata{}, fmt.Errorf("shim connector is not configured")
	}
	return helper.NewChaincodeServiceExecutor(connector).Execute(ctx, execCtx, inv)
}
func (e *lifecycleExecutor) resolveCommittedDefinition(ctx context.Context, name, version string) (lifecycle.CommittedDefinition, bool, error) {
	if name != "" {
		return e.store.GetCommitted(ctx, name)
	}
	defs, err := e.store.ListCommitted(ctx, "", "")
	if err != nil {
		return lifecycle.CommittedDefinition{}, false, err
	}
	if len(defs) == 0 {
		return lifecycle.CommittedDefinition{}, false, nil
	}
	if len(defs) > 1 {
		return lifecycle.CommittedDefinition{}, false, fmt.Errorf("chaincode name is required when multiple deployments are active")
	}
	return defs[0], true, nil
}
func (e *lifecycleExecutor) resolveChaincodeConnection(ctx context.Context, def lifecycle.ChaincodeDefinition) (lifecycle.ResolvedChaincodeConnection, bool, error) {
	c, ok, err := e.store.GetResolvedConnection(ctx, e.localMSPID, def)
	if err != nil || ok {
		return c, ok, err
	}
	if e.resolver == nil {
		return c, false, nil
	}
	c, ok, err = e.resolver.Resolve(ctx, chaincodeResolverRequest{ChannelID: e.store.ChannelID(), MSPID: e.localMSPID, Definition: def})
	if err != nil || !ok {
		return c, ok, err
	}
	c, err = e.store.PutResolvedConnection(ctx, c)
	return c, err == nil, err
}
func lifecycleIdentityFromExecution(execCtx *helper.ExecutionContext) (string, string) {
	return string(execCtx.Decorations()["compat.chaincode_name"]), string(execCtx.Decorations()["compat.chaincode_version"])
}
func (s *Service) selectLifecycleDefinition(ctx context.Context, req InvocationRequest) (InvocationRequest, error) {
	if s.lifecycle == nil {
		return req, nil
	}
	if err := s.syncLifecycleFromLedger(ctx); err != nil {
		return req, fmt.Errorf("refresh committed deployments: %w", err)
	}
	if req.ChaincodeName == "" {
		return req, nil
	}
	d, ok, err := s.lifecycle.GetCommitted(ctx, req.ChaincodeName)
	if err != nil {
		return req, err
	}
	if !ok {
		return req, status.Errorf(codes.NotFound, "chaincode %s has no committed deployment", req.ChaincodeName)
	}
	req.definition = &d
	req.ChaincodeVersion = d.Definition.Version
	return req, nil
}

const GRPCLifecycleBindingMetadata = "x-compat-lifecycle-binding"

type LifecycleExecutionBinding struct {
	MSPID            string `json:"msp_id,omitempty"`
	Namespace        string `json:"namespace,omitempty"`
	ChaincodeName    string `json:"chaincode_name,omitempty"`
	ChaincodeVersion string `json:"chaincode_version,omitempty"`
	Sequence         int64  `json:"sequence,omitempty"`
	PackageID        string `json:"package_id,omitempty"`
	PackageAddress   string `json:"package_address,omitempty"`
}

func (s *Service) lifecycleExecutionBinding(ctx context.Context, req InvocationRequest, namespace string) *LifecycleExecutionBinding {
	if s == nil || s.lifecycle == nil || s.cfg.Identity == nil || req.ChaincodeName == "" {
		return nil
	}
	d, ok, err := s.lifecycle.GetCommitted(ctx, req.ChaincodeName)
	if req.definition != nil {
		d, ok, err = *req.definition, true, nil
	}
	if err != nil || !ok {
		return nil
	}
	b := &LifecycleExecutionBinding{MSPID: s.cfg.Identity.MspID, Namespace: namespace, ChaincodeName: d.Definition.Name, ChaincodeVersion: d.Definition.Version, Sequence: d.Definition.Sequence}
	if c, ok, err := s.lifecycle.GetResolvedConnection(ctx, b.MSPID, d.Definition); err == nil && ok {
		applyResolvedBinding(b, c)
	}
	return b
}
func applyResolvedBinding(b *LifecycleExecutionBinding, c lifecycle.ResolvedChaincodeConnection) {
	if b != nil {
		b.PackageAddress = c.Address
		b.PackageID = c.PackageID
	}
}
func lifecycleDefinitionsMatch(a, b lifecycle.ChaincodeDefinition) bool { return a == b }
func lifecycleBindings(local helperExecutionResult, remote []helperExecutionResult) []LifecycleExecutionBinding {
	out := make([]LifecycleExecutionBinding, 0, 1+len(remote))
	if local.Binding != nil {
		out = append(out, *local.Binding)
	}
	for _, result := range remote {
		if result.Binding != nil {
			out = append(out, *result.Binding)
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		return out[i].MSPID < out[j].MSPID
	})
	return out
}

func setLifecycleBindingMetadata(ctx context.Context, binding *LifecycleExecutionBinding) error {
	if binding == nil {
		return nil
	}
	value, err := encodeLifecycleBinding(binding)
	if err != nil {
		return err
	}
	return grpc.SetHeader(ctx, metadata.Pairs(GRPCLifecycleBindingMetadata, value))
}

func lifecycleBindingFromMetadata(md metadata.MD) (*LifecycleExecutionBinding, error) {
	values := md.Get(GRPCLifecycleBindingMetadata)
	if len(values) == 0 {
		return nil, nil
	}
	return decodeLifecycleBinding(values[0])
}

func encodeLifecycleBinding(binding *LifecycleExecutionBinding) (string, error) {
	raw, err := json.Marshal(binding)
	if err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(raw), nil
}

func decodeLifecycleBinding(value string) (*LifecycleExecutionBinding, error) {
	raw, err := base64.StdEncoding.DecodeString(value)
	if err != nil {
		return nil, err
	}
	var binding LifecycleExecutionBinding
	if err := json.Unmarshal(raw, &binding); err != nil {
		return nil, err
	}
	return &binding, nil
}

func (cfg Config) lifecycleNamespace() string {
	if cfg.LifecycleNamespace != "" {
		return cfg.LifecycleNamespace
	}
	return lifecycle.DefaultLedgerNamespace
}

// syncLifecycleFromLedger is called at startup and before definition selection.
// One repeatable-read view keeps the index and active definitions consistent.
// No watcher, timer, approval RPC or local activation before commitment exists.
func (s *Service) syncLifecycleFromLedger(ctx context.Context) error {
	if s == nil || s.lifecycle == nil || s.queryService == nil {
		return nil
	}
	s.lifecycleSyncMu.Lock()
	defer s.lifecycleSyncMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	view, err := lifecycle.BeginView(ctx, s.queryService)
	if err != nil {
		return err
	}
	defer lifecycle.EndView(ctx, s.queryService, view)
	namespace := s.cfg.lifecycleNamespace()
	highKey := lifecycle.LifecycleHighWatermarkKey(s.cfg.ChannelID)
	rows, err := lifecycle.ReadRows(ctx, s.queryService, view, namespace, highKey)
	if err != nil {
		return err
	}
	var high uint64
	if row := rows[highKey]; row != nil {
		high, err = lifecycle.UnmarshalLifecycleHighWatermark(row.Value)
		if err != nil {
			return err
		}
	}
	previous := s.lifecycle.Watermark()
	if high < previous {
		return fmt.Errorf("deployment index moved backwards; restart after resetting the ledger")
	}
	if high == previous {
		return nil
	}
	definitions := map[string]lifecycle.ChaincodeDefinition{}
	const batchSize = 64
	for start := previous + 1; start <= high; {
		end := start + min(uint64(batchSize)-1, high-start)
		var keys []string
		for offset := uint64(0); offset <= end-start; offset++ {
			n := start + offset
			keys = append(keys, lifecycle.LifecycleIndexEntryKey(s.cfg.ChannelID, n))
		}
		entries, err := lifecycle.ReadRows(ctx, s.queryService, view, namespace, keys...)
		if err != nil {
			return err
		}
		var indexes []lifecycle.LifecycleIndexEntry
		var defKeys []string
		seenKeys := map[string]bool{}
		for offset := uint64(0); offset <= end-start; offset++ {
			n := start + offset
			key := lifecycle.LifecycleIndexEntryKey(s.cfg.ChannelID, n)
			row := entries[key]
			if row == nil {
				return fmt.Errorf("missing deployment index entry %s", key)
			}
			entry, err := lifecycle.UnmarshalLifecycleIndexEntry(row.Value)
			if err != nil {
				return err
			}
			if entry.ChannelID != s.cfg.ChannelID || entry.Number != n {
				return fmt.Errorf("deployment index identity mismatch at %s", key)
			}
			indexes = append(indexes, entry)
			if !seenKeys[entry.DefinitionKey] {
				defKeys = append(defKeys, entry.DefinitionKey)
				seenKeys[entry.DefinitionKey] = true
			}
		}
		records, err := lifecycle.ReadRows(ctx, s.queryService, view, namespace, defKeys...)
		if err != nil {
			return err
		}
		for _, entry := range indexes {
			row := records[entry.DefinitionKey]
			if row == nil {
				return fmt.Errorf("missing deployed definition %s", entry.DefinitionKey)
			}
			record, err := lifecycle.UnmarshalLedgerDefinition(row.Value)
			if err != nil {
				return err
			}
			if record.ChannelID != entry.ChannelID || record.Name != entry.Name || record.Sequence < entry.Sequence || (record.Sequence == entry.Sequence && record.Version != entry.Version) {
				return fmt.Errorf("deployment definition identity/revision mismatch")
			}
			definitions[record.Name] = lifecycle.ChaincodeDefinitionFromLedger(record)
		}
		if end == high {
			break
		}
		start = end + 1
	}
	defs := make([]lifecycle.ChaincodeDefinition, 0, len(definitions))
	for _, d := range definitions {
		defs = append(defs, d)
	}
	if err := s.lifecycle.ApplyCommitted(ctx, defs, high); err != nil {
		return err
	}
	loggerOrNoop(s.logger).Infof("deployment registry refreshed namespace=%s index=%d definitions=%d", namespace, high, len(defs))
	return nil
}
