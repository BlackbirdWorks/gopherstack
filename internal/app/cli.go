package app

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"time"
)

const (
	defaultPort    = "8000"
	defaultRegion  = "us-east-1"
	defaultTimeout = 30 * time.Second
	// 8s, not 5s: net/http.Server.Shutdown won't treat a connection accepted
	// but never read from as idle until it's 5s old (net/http Issue 22682,
	// unexported/unconfigurable), plus up to ~1s of Unix-second truncation
	// slop and 500ms poll granularity. A same-or-lower budget races that
	// floor and loses under load; measured stalls topped out at 5.34s.
	shutdownTimeout          = 8 * time.Second
	healthCheckTimeout       = 5 * time.Second
	configFilename           = "config.json"
	defaultReadHeaderTimeout = 5 * time.Second
	configDirPerm            = 0o700
	configFilePerm           = 0o600

	keyMessageField      = "message"
	logLevelDebug        = "debug"
	demoAppName          = "demo-app"
	contentTypeJSON      = "application/json"
	emrServerlessRoleARN = "arn:aws:iam::000000000000:role/EMRServerlessRole"
	envProduction        = "production"
	kinesisServiceName   = "kinesis"
	compressionOff       = "off"
)

// rootCLI is the top-level kong grammar. The server flags live in Serve
// (the default command); "health" is an explicit subcommand used as a
// Docker healthcheck from scratch containers.
type rootCLI struct {
	Health    HealthCmd    `cmd:"" help:"Check server health (for Docker healthcheck)."`
	Start     StartCmd     `cmd:"" help:"Start a local Gopherstack (container or --host)."`
	Stop      StopCmd      `cmd:"" help:"Stop the Gopherstack started by 'start'."`
	Status    StatusCmd    `cmd:"" help:"Show running state, version, uptime and services."`
	Logs      LogsCmd      `cmd:"" help:"Show or follow the managed instance logs."`
	Reset     ResetCmd     `cmd:"" help:"Reset in-memory state on the running server."`
	Snapshot  SnapshotCmd  `cmd:"" help:"Save, load and list state snapshots (alias of pod)."`
	Pod       PodCmd       `cmd:"" help:"Manage named state snapshots (pods) on a running server."`
	Replicate ReplicateCmd `cmd:"" help:"Copy resources from real AWS into a running server."`
	Mcp       McpCmd       `cmd:"" help:"Serve MCP tools over stdio for a running Gopherstack."`
	Serve     CLI          `cmd:"" help:"Start the Gopherstack server."                            default:"withargs"`
}

// HealthCmd checks a running Gopherstack instance's health endpoint.
type HealthCmd struct {
	Port string `name:"port" env:"PORT" default:"8000" help:"Port of the running server to check."` //nolint:lll // config struct tags are intentionally verbose
}

var ErrHealthCheckFailed = errors.New("health check failed")

// Run executes the health check. Returns nil on success.
func (h *HealthCmd) Run() error {
	ctx, cancel := context.WithTimeout(context.Background(), healthCheckTimeout)
	defer cancel()

	client := &http.Client{}

	targetURL := &url.URL{
		Scheme: "http",
		Host:   "localhost:" + h.Port,
		Path:   "/_gopherstack/health",
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL.String(), nil)
	if err != nil {
		return fmt.Errorf("create health check request: %w", err)
	}

	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrHealthCheckFailed, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%w: status %d", ErrHealthCheckFailed, resp.StatusCode)
	}

	fmt.Fprintln(os.Stdout, "ok")

	return nil
}
