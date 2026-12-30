package docdb

import (
	"context"
	"slices"
)

const (
	serverlessPlatformVersion = "1"
	serverlessMinDCU          = 0.5
	serverlessMaxDCU          = 256.0
)

// ServerlessPlatformVersion is one Serverless v2 platform version of an engine.
type ServerlessPlatformVersion struct {
	Engine      string
	Version     string
	Description string
	Status      string
	MinCapacity float64
	MaxCapacity float64
	IsDefault   bool
}

// serverlessEngineVersions lists the engine versions that run Serverless v2 (5.0 only).
func serverlessEngineVersions() []string { return []string{docDBEngineVersion5} }

// serverlessPlatformFor returns the platform version a serverless cluster of this engine version runs.
func serverlessPlatformFor(engine, engineVersion string) string {
	if engine != docDBEngine {
		return ""
	}

	if slices.Contains(serverlessEngineVersions(), engineVersion) {
		return serverlessPlatformVersion
	}

	return ""
}

// DescribeServerlessV2PlatformVersions lists the platform versions for engines that support Serverless v2.
func (b *InMemoryBackend) DescribeServerlessV2PlatformVersions(
	_ context.Context,
	engine, version string,
	defaultOnly, includeAll bool,
) []ServerlessPlatformVersion {
	all := []ServerlessPlatformVersion{{
		Engine:      docDBEngine,
		Version:     serverlessPlatformVersion,
		Description: "Amazon DocumentDB Serverless v2 platform version " + serverlessPlatformVersion,
		Status:      "enabled",
		MinCapacity: serverlessMinDCU,
		MaxCapacity: serverlessMaxDCU,
		IsDefault:   true,
	}}

	out := make([]ServerlessPlatformVersion, 0, len(all))

	for _, v := range all {
		switch {
		case engine != "" && v.Engine != engine,
			version != "" && v.Version != version,
			defaultOnly && !v.IsDefault,
			!includeAll && v.Status != "enabled":
			continue
		}

		out = append(out, v)
	}

	return out
}
