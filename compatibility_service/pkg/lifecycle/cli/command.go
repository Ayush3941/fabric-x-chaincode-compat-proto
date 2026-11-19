// SPDX-License-Identifier: Apache-2.0

package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"time"

	"compatibility_service/pkg/lifecycle"
	"github.com/hyperledger/fabric-x-common/api/committerpb"
	"github.com/hyperledger/fabric-x-sdk/network"
	"github.com/spf13/cobra"
	"go.yaml.in/yaml/v3"
)

type tlsConfig struct {
	Enabled    *bool    `yaml:"enabled"`
	ClientCert string   `yaml:"clientCert"`
	ClientKey  string   `yaml:"clientKey"`
	RootCerts  []string `yaml:"rootCerts"`
	ServerName string   `yaml:"serverName"`
}

// clientConfig reads the public fxconfig YAML shape. MSP/orderer/notification
// settings remain available to fxconfig; unsigned preparation uses only reads.
type clientConfig struct {
	TLS     tlsConfig `yaml:"tls"`
	Orderer struct {
		Channel string `yaml:"channel"`
	} `yaml:"orderer"`
	Queries struct {
		Address           string        `yaml:"address"`
		ConnectionTimeout time.Duration `yaml:"connectionTimeout"`
		TLS               *tlsConfig    `yaml:"tls"`
	} `yaml:"queries"`
}

func NewCommand() *cobra.Command {
	cmd := &cobra.Command{Use: "lifecycle", Short: "Prepare a chaincode deployment for fxconfig endorsement and submission", Args: cobra.NoArgs}
	cmd.RunE = func(cmd *cobra.Command, _ []string) error { return cmd.Help() }
	cmd.PersistentFlags().StringP("config", "c", "", "Path to the fxconfig YAML used for deployment reads and later endorsement/submission")
	cmd.AddCommand(newInstallCommand())
	return cmd
}
func newInstallCommand() *cobra.Command {
	var def lifecycle.ChaincodeDefinition
	var namespace, output string
	cmd := &cobra.Command{Use: "install -n NAME -v VERSION --sequence N --output FILE", Short: "Generate one unsigned native deployment artifact; do not submit or activate it", Args: cobra.NoArgs}
	cmd.Flags().StringVarP(&def.Name, "name", "n", "", "Logical chaincode name")
	cmd.Flags().StringVarP(&def.Version, "version", "v", "", "Descriptive version of the new definition")
	cmd.Flags().Int64Var(&def.Sequence, "sequence", 1, "Definition revision; starts at 1 and advances by one")
	cmd.Flags().StringVar(&namespace, "deployment-namespace", lifecycle.DefaultLedgerNamespace, "Fabric-X namespace holding administrator-governed definitions")
	cmd.Flags().StringVar(&output, "output", "", "Unsigned fxconfig-compatible JSON artifact")
	for _, flag := range []string{"name", "version", "output"} {
		_ = cmd.MarkFlagRequired(flag)
	}
	cmd.RunE = func(cmd *cobra.Command, _ []string) error {
		file, _ := cmd.Flags().GetString("config")
		cfg, peerCfg, err := loadClientConfig(file)
		if err != nil {
			return err
		}
		timeout := cfg.Queries.ConnectionTimeout
		if timeout <= 0 {
			timeout = 30 * time.Second
		}
		ctx, cancel := context.WithTimeout(cmd.Context(), timeout)
		defer cancel()
		peer, err := network.NewPeer(peerCfg)
		if err != nil {
			return fmt.Errorf("connect query service: %w", err)
		}
		defer peer.Close() //nolint:errcheck
		artifact, err := lifecycle.PrepareDeployment(ctx, committerpb.NewQueryServiceClient(peer.Connection()), cfg.Orderer.Channel, namespace, def)
		if err != nil {
			return fmt.Errorf("prepare deployment: %w", err)
		}
		data, err := json.MarshalIndent(artifact, "", "  ")
		if err != nil {
			return err
		}
		data = append(data, '\n')
		if err := os.MkdirAll(filepath.Dir(output), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(output, data, 0o644); err != nil {
			return fmt.Errorf("write deployment artifact: %w", err)
		}
		return json.NewEncoder(cmd.OutOrStdout()).Encode(struct {
			TxID       string                        `json:"tx_id"`
			Unsigned   bool                          `json:"unsigned"`
			Submitted  bool                          `json:"submitted"`
			Namespace  string                        `json:"namespace"`
			Definition lifecycle.ChaincodeDefinition `json:"definition"`
			Output     string                        `json:"output"`
		}{artifact.TxID, true, false, namespace, def, output})
	}
	return cmd
}
func loadClientConfig(file string) (clientConfig, network.PeerConf, error) {
	var cfg clientConfig
	if file == "" {
		return cfg, network.PeerConf{}, fmt.Errorf("config is required")
	}
	data, err := os.ReadFile(file)
	if err != nil {
		return cfg, network.PeerConf{}, fmt.Errorf("read fxconfig configuration: %w", err)
	}
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return cfg, network.PeerConf{}, fmt.Errorf("invalid fxconfig configuration: %w", err)
	}
	if cfg.Orderer.Channel == "" {
		return cfg, network.PeerConf{}, fmt.Errorf("orderer.channel is required")
	}
	if _, _, err := net.SplitHostPort(cfg.Queries.Address); err != nil {
		return cfg, network.PeerConf{}, fmt.Errorf("queries.address must be host:port: %w", err)
	}
	if cfg.Queries.ConnectionTimeout < 0 {
		return cfg, network.PeerConf{}, fmt.Errorf("queries.connectionTimeout cannot be negative")
	}
	tls := cfg.TLS
	if override := cfg.Queries.TLS; override != nil {
		if override.Enabled != nil {
			tls.Enabled = override.Enabled
		}
		if override.ClientCert != "" {
			tls.ClientCert = override.ClientCert
		}
		if override.ClientKey != "" {
			tls.ClientKey = override.ClientKey
		}
		if override.RootCerts != nil {
			tls.RootCerts = override.RootCerts
		}
		if override.ServerName != "" {
			tls.ServerName = override.ServerName
		}
	}
	netTLS := network.TLSConfig{Mode: "none"}
	if tls.Enabled != nil && *tls.Enabled {
		netTLS = network.TLSConfig{Mode: "tls", CertPath: tls.ClientCert, KeyPath: tls.ClientKey, CACertPaths: tls.RootCerts, ServerName: tls.ServerName}
		if tls.ClientCert != "" || tls.ClientKey != "" {
			if tls.ClientCert == "" || tls.ClientKey == "" {
				return cfg, network.PeerConf{}, fmt.Errorf("both TLS clientCert and clientKey are required")
			}
			netTLS.Mode = "mtls"
		}
	}
	return cfg, network.PeerConf{Address: cfg.Queries.Address, TLS: netTLS}, nil
}
