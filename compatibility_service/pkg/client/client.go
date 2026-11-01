// SPDX-License-Identifier: Apache-2.0

// Package client contains configuration and connection setup shared by the
// custom ProcessProposal CLI and the official Gateway SDK CLI.
package client

import (
	"encoding/json"
	"fmt"
	"net"
	"os"
	"strconv"

	"compatibility_service/pkg/config"
	"github.com/hyperledger/fabric-x-common/common/viperutil"
	sdk "github.com/hyperledger/fabric-x-sdk"
	"github.com/hyperledger/fabric-x-sdk/identity"
	"github.com/hyperledger/fabric-x-sdk/network"
)

// Config is the existing sampleconfig/client*.yaml format used by both CLIs.
type Config struct {
	ChannelID    string                 `mapstructure:"channel-id"`
	Protocol     string                 `mapstructure:"protocol"`
	Identity     *config.IdentityConfig `mapstructure:"identity"`
	Orchestrator *config.ClientConfig   `mapstructure:"orchestrator"`
}

// TxInput follows the Fabric CLI's function/argument JSON convention.
type TxInput struct {
	Function  string            `json:"Function"`
	Args      []string          `json:"Args"`
	Transient map[string]string `json:"Transient"`
}

func LoadConfig(path, hostOverride string) (Config, error) {
	f, err := os.Open(path)
	if err != nil {
		return Config{}, fmt.Errorf("open config: %w", err)
	}
	defer f.Close() //nolint:errcheck
	parser := viperutil.New()
	if err := parser.ReadConfig(f); err != nil {
		return Config{}, fmt.Errorf("read config: %w", err)
	}
	var cfg Config
	if err := parser.EnhancedExactUnmarshal(&cfg); err != nil {
		return Config{}, fmt.Errorf("invalid config: %w", err)
	}
	if hostOverride != "" {
		endpoint, err := parseHostEndpoint(hostOverride)
		if err != nil {
			return Config{}, err
		}
		if cfg.Orchestrator == nil {
			cfg.Orchestrator = &config.ClientConfig{}
		}
		cfg.Orchestrator.Endpoint = endpoint
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, fmt.Errorf("invalid config: %w", err)
	}
	return cfg, nil
}

func (cfg Config) Validate() error {
	if cfg.ChannelID == "" {
		return fmt.Errorf("channel-id is required")
	}
	if cfg.Orchestrator == nil || cfg.Orchestrator.Endpoint == nil {
		return fmt.Errorf("orchestrator.endpoint is required")
	}
	endpoint := cfg.Orchestrator.Endpoint
	if endpoint.Host == "" || endpoint.Port < 1 || endpoint.Port > 65535 {
		return fmt.Errorf("orchestrator.endpoint must have a host and a port between 1 and 65535")
	}
	if cfg.Identity == nil || cfg.Identity.MspID == "" || cfg.Identity.MSPDir == "" {
		return fmt.Errorf("identity.msp-id and identity.msp-dir are required")
	}
	return nil
}

func parseHostEndpoint(value string) (*config.Endpoint, error) {
	host, portString, err := net.SplitHostPort(value)
	if err != nil {
		return nil, fmt.Errorf("invalid host %q: expected host:port", value)
	}
	port, err := strconv.Atoi(portString)
	if err != nil || host == "" || port < 1 || port > 65535 {
		return nil, fmt.Errorf("invalid host %q: a host and port between 1 and 65535 are required", value)
	}
	return &config.Endpoint{Host: host, Port: port}, nil
}

func ParseTxArgs(input string) (TxInput, [][]byte, map[string][]byte, error) {
	var tx TxInput
	if err := json.Unmarshal([]byte(input), &tx); err != nil {
		return TxInput{}, nil, nil, fmt.Errorf("invalid transaction JSON: %w", err)
	}
	args := make([][]byte, 0, 1+len(tx.Args))
	if tx.Function != "" {
		args = append(args, []byte(tx.Function))
	}
	for _, arg := range tx.Args {
		args = append(args, []byte(arg))
	}
	var transient map[string][]byte
	if len(tx.Transient) > 0 {
		transient = make(map[string][]byte, len(tx.Transient))
		for key, value := range tx.Transient {
			transient[key] = []byte(value)
		}
	}
	return tx, args, transient, nil
}

type Connection struct {
	Peer   *network.Peer
	Signer sdk.Signer
}

func Connect(cfg Config) (*Connection, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	signer, err := identity.SignerFromMSP(cfg.Identity.MSPDir, cfg.Identity.MspID)
	if err != nil {
		return nil, fmt.Errorf("load identity: %w", err)
	}
	peer, err := network.NewPeer(cfg.Orchestrator.ToPeerConf())
	if err != nil {
		return nil, fmt.Errorf("create orchestrator grpc client: %w", err)
	}
	return &Connection{Peer: peer, Signer: signer}, nil
}

func (c *Connection) Close() error { return c.Peer.Close() }
