// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"time"
)

// ChaincodeDefinition is the shared deployment record. Runtime addresses belong
// to each organization's resolver; initialization is application-managed.
type ChaincodeDefinition struct {
	Name     string `json:"name"`
	Version  string `json:"version"`
	Sequence int64  `json:"sequence"`
}

type CommittedDefinition struct {
	Definition  ChaincodeDefinition `json:"definition"`
	CommittedAt string              `json:"committed_at"`
}

// ResolvedChaincodeConnection is a volatile, organization-local runtime binding.
type ResolvedChaincodeConnection struct {
	MSPID     string `json:"msp_id"`
	Name      string `json:"name"`
	Version   string `json:"version"`
	Sequence  int64  `json:"sequence"`
	Address   string `json:"address"`
	TLSMode   string `json:"tls_mode,omitempty"`
	PackageID string `json:"package_id,omitempty"`
	CachedAt  string `json:"cached_at"`
}

// Store caches only active committed definitions and current runtime bindings.
// It contains no installation, approval, initialization or pending-work tables.
type Store struct {
	mu          sync.RWMutex
	channelID   string
	definitions map[string]CommittedDefinition
	connections map[string]ResolvedChaincodeConnection
	watermark   uint64
	closed      bool
}

func NewMemoryStore(channelID string) (*Store, error) {
	if strings.TrimSpace(channelID) == "" {
		return nil, fmt.Errorf("channel ID is required")
	}
	return &Store{channelID: channelID, definitions: map[string]CommittedDefinition{}, connections: map[string]ResolvedChaincodeConnection{}}, nil
}
func (s *Store) ChannelID() string { return s.channelID }
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	clear(s.definitions)
	clear(s.connections)
	return nil
}
func (s *Store) Watermark() uint64 { s.mu.RLock(); defer s.mu.RUnlock(); return s.watermark }
func (s *Store) GetCommitted(ctx context.Context, name string) (CommittedDefinition, bool, error) {
	if err := ctx.Err(); err != nil {
		return CommittedDefinition{}, false, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return CommittedDefinition{}, false, fmt.Errorf("deployment cache is closed")
	}
	d, ok := s.definitions[name]
	return d, ok, nil
}
func (s *Store) ListCommitted(ctx context.Context, name, version string) ([]CommittedDefinition, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, fmt.Errorf("deployment cache is closed")
	}
	var out []CommittedDefinition
	for _, d := range s.definitions {
		if (name == "" || name == d.Definition.Name) && (version == "" || version == d.Definition.Version) {
			out = append(out, d)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Definition.Name < out[j].Definition.Name })
	return out, nil
}

// ApplyCommitted atomically advances a snapshot. Old sequence bindings are
// discarded, so upgrades do not grow the runtime cache indefinitely.
func (s *Store) ApplyCommitted(ctx context.Context, defs []ChaincodeDefinition, watermark uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, d := range defs {
		if err := validateDefinition(d); err != nil {
			return err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return fmt.Errorf("deployment cache is closed")
	}
	if watermark < s.watermark {
		return fmt.Errorf("deployment index moved backwards; restart after resetting the ledger")
	}
	for _, d := range defs {
		old, exists := s.definitions[d.Name]
		if exists && (d.Sequence < old.Definition.Sequence || (d.Sequence == old.Definition.Sequence && d != old.Definition)) {
			return fmt.Errorf("committed definition for %s regressed or changed without a new sequence", d.Name)
		}
	}
	for _, d := range defs {
		old, exists := s.definitions[d.Name]
		if exists && old.Definition == d {
			continue
		}
		s.definitions[d.Name] = CommittedDefinition{Definition: d, CommittedAt: time.Now().UTC().Format(time.RFC3339Nano)}
		for k, v := range s.connections {
			if v.Name == d.Name {
				delete(s.connections, k)
			}
		}
	}
	s.watermark = watermark
	return nil
}
func (s *Store) UpsertCommittedFromLedger(ctx context.Context, def ChaincodeDefinition) (CommittedDefinition, error) {
	if err := s.ApplyCommitted(ctx, []ChaincodeDefinition{def}, s.Watermark()); err != nil {
		return CommittedDefinition{}, err
	}
	d, _, err := s.GetCommitted(ctx, def.Name)
	return d, err
}
func connectionKey(mspID, name string) string { return mspID + "\x00" + name }
func (s *Store) GetResolvedConnection(ctx context.Context, mspID string, def ChaincodeDefinition) (ResolvedChaincodeConnection, bool, error) {
	if err := ctx.Err(); err != nil {
		return ResolvedChaincodeConnection{}, false, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return ResolvedChaincodeConnection{}, false, fmt.Errorf("deployment cache is closed")
	}
	c, ok := s.connections[connectionKey(mspID, def.Name)]
	return c, ok && c.Version == def.Version && c.Sequence == def.Sequence, nil
}
func (s *Store) PutResolvedConnection(ctx context.Context, c ResolvedChaincodeConnection) (ResolvedChaincodeConnection, error) {
	if err := ctx.Err(); err != nil {
		return ResolvedChaincodeConnection{}, err
	}
	if c.MSPID == "" || c.Address == "" {
		return c, fmt.Errorf("runtime MSP ID and address are required")
	}
	if err := validateDefinition(ChaincodeDefinition{Name: c.Name, Version: c.Version, Sequence: c.Sequence}); err != nil {
		return c, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return c, fmt.Errorf("deployment cache is closed")
	}
	if d, ok := s.definitions[c.Name]; ok && (d.Definition.Sequence != c.Sequence || d.Definition.Version != c.Version) {
		return c, fmt.Errorf("runtime binding does not match active definition")
	}
	c.CachedAt = time.Now().UTC().Format(time.RFC3339Nano)
	s.connections[connectionKey(c.MSPID, c.Name)] = c
	return c, nil
}
func validateDefinition(def ChaincodeDefinition) error {
	if strings.TrimSpace(def.Name) == "" || strings.TrimSpace(def.Name) != def.Name {
		return fmt.Errorf("chaincode name is required and must not have surrounding whitespace")
	}
	if strings.TrimSpace(def.Version) == "" || strings.TrimSpace(def.Version) != def.Version {
		return fmt.Errorf("version is required and must not have surrounding whitespace")
	}
	if def.Sequence <= 0 {
		return fmt.Errorf("sequence must be greater than zero")
	}
	return nil
}
func ValidateNextSequence(current *ChaincodeDefinition, next ChaincodeDefinition) error {
	if err := validateDefinition(next); err != nil {
		return err
	}
	if current == nil {
		if next.Sequence != 1 {
			return fmt.Errorf("initial sequence for chaincode=%s must be 1; requested sequence=%d", next.Name, next.Sequence)
		}
		return nil
	}
	if current.Name != next.Name {
		return fmt.Errorf("chaincode name cannot change within a definition revision")
	}
	if current.Sequence == math.MaxInt64 {
		return fmt.Errorf("chaincode sequence is exhausted")
	}
	if next.Sequence != current.Sequence+1 {
		return fmt.Errorf("next sequence for chaincode=%s must be %d; active sequence=%d requested sequence=%d", next.Name, current.Sequence+1, current.Sequence, next.Sequence)
	}
	return nil
}
