package app

import (
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"

	ociapigateway "github.com/blackbirdworks/gopherstack/services/ociapigateway"
	ociartifacts "github.com/blackbirdworks/gopherstack/services/ociartifacts"
	ocioke "github.com/blackbirdworks/gopherstack/services/ocicontainerengine"
	ocicontainerinstances "github.com/blackbirdworks/gopherstack/services/ocicontainerinstances"
	ocidatabase "github.com/blackbirdworks/gopherstack/services/ocidatabase"
	ocidns "github.com/blackbirdworks/gopherstack/services/ocidns"
	ocievents "github.com/blackbirdworks/gopherstack/services/ocievents"
	ocifilestorage "github.com/blackbirdworks/gopherstack/services/ocifilestorage"
	ociloadbalancer "github.com/blackbirdworks/gopherstack/services/ociloadbalancer"
	ocilogging "github.com/blackbirdworks/gopherstack/services/ocilogging"
	ocimonitoring "github.com/blackbirdworks/gopherstack/services/ocimonitoring"
	ocimysqlbackend "github.com/blackbirdworks/gopherstack/services/ocimysql"
	ocinosql "github.com/blackbirdworks/gopherstack/services/ocinosql"
)

func TestReserveFixedServicePorts_OCIAPIGateway(t *testing.T) {
	t.Parallel()

	assert.Equal(t, 8163, ociapigateway.DefaultPort)

	tests := []struct {
		name      string
		wantTaken bool
	}{
		{"port inside pool range", true},
		{"port outside pool range", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			alloc, port := fixedPortPool(t, tt.wantTaken, ociapigateway.DefaultPort)

			cli := CLI{OCIAPIGateway: ociapigateway.Settings{Port: port}}
			reserveFixedServicePorts(t.Context(), slog.Default(), alloc, cli)

			assert.Equal(t, tt.wantTaken, alloc.IsAllocated(port))
		})
	}
}

func TestReserveFixedServicePorts_OCIArtifacts(t *testing.T) {
	t.Parallel()

	assert.Equal(t, 8166, ociartifacts.DefaultPort)

	tests := []struct {
		name      string
		wantTaken bool
	}{
		{"port inside pool range", true},
		{"port outside pool range", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			alloc, port := fixedPortPool(t, tt.wantTaken, ociartifacts.DefaultPort)

			cli := CLI{OCIArtifacts: ociartifacts.Settings{Port: port}}
			reserveFixedServicePorts(t.Context(), slog.Default(), alloc, cli)

			assert.Equal(t, tt.wantTaken, alloc.IsAllocated(port))
		})
	}
}

func TestReserveFixedServicePorts_OCIContainerEngine(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		wantTaken bool
	}{
		{"port inside pool range", true},
		{"port outside pool range", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			alloc, port := fixedPortPool(t, tt.wantTaken, ocioke.DefaultPort)

			cli := CLI{OCIContainerEngine: ocioke.Settings{Port: port}}
			reserveFixedServicePorts(t.Context(), slog.Default(), alloc, cli)

			assert.Equal(t, tt.wantTaken, alloc.IsAllocated(port))
		})
	}
}

func TestReserveFixedServicePorts_OCIContainerInstances(t *testing.T) {
	t.Parallel()

	assert.Equal(t, 8167, ocicontainerinstances.DefaultPort)

	tests := []struct {
		name      string
		wantTaken bool
	}{
		{"port inside pool range", true},
		{"port outside pool range", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			alloc, port := fixedPortPool(t, tt.wantTaken, ocicontainerinstances.DefaultPort)

			cli := CLI{OCIContainerInstances: ocicontainerinstances.Settings{Port: port}}
			reserveFixedServicePorts(t.Context(), slog.Default(), alloc, cli)

			assert.Equal(t, tt.wantTaken, alloc.IsAllocated(port))
		})
	}
}

func TestReserveFixedServicePorts_OCIDatabase(t *testing.T) {
	t.Parallel()

	assert.Equal(t, 8170, ocidatabase.DefaultPort)

	tests := []struct {
		name      string
		wantTaken bool
	}{
		{"port inside pool range", true},
		{"port outside pool range", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			alloc, port := fixedPortPool(t, tt.wantTaken, ocidatabase.DefaultPort)

			settings := ocidatabase.DefaultSettings()
			settings.Port = port
			cli := CLI{OCIDatabase: settings}
			reserveFixedServicePorts(t.Context(), slog.Default(), alloc, cli)

			assert.Equal(t, tt.wantTaken, alloc.IsAllocated(port))
		})
	}
}

func TestOCIDatabaseEngineFollowsGlobalSwitch(t *testing.T) {
	t.Parallel()

	tests := []struct {
		cli  func() *CLI
		name string
		want string
	}{
		{
			name: "stub-default", want: ocidatabase.EngineStub,
			cli: func() *CLI { return &CLI{OCIDatabase: ocidatabase.DefaultSettings()} },
		},
		{
			name: "explicit-docker", want: ocidatabase.EngineDocker,
			cli: func() *CLI { return &CLI{OCIDatabase: ocidatabase.Settings{Engine: ocidatabase.EngineDocker}} },
		},
		{
			name: "engines-switch", want: ocidatabase.EngineDocker,
			cli: func() *CLI {
				return &CLI{
					OCIDatabase: ocidatabase.DefaultSettings(),
					engineModes: map[string]string{"oci-database-engine": ocidatabase.EngineDocker},
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.cli().GetOCIDatabaseEngine())
		})
	}
}

func TestReserveFixedServicePorts_OCIDNS(t *testing.T) {
	t.Parallel()

	assert.Equal(t, 8168, ocidns.DefaultPort)
	assert.Equal(t, 8169, ocidns.DefaultDNSPort)

	tests := []struct {
		name      string
		wantTaken bool
	}{
		{"ports inside pool range", true},
		{"ports outside pool range", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			alloc, ports := fixedPortPools(t, tt.wantTaken, ocidns.DefaultPort, ocidns.DefaultDNSPort)

			settings := ocidns.DefaultSettings()
			settings.Port, settings.DNSPort = ports[0], ports[1]
			cli := CLI{OCIDNS: settings}
			reserveFixedServicePorts(t.Context(), slog.Default(), alloc, cli)

			assert.Equal(t, tt.wantTaken, alloc.IsAllocated(ports[0]))
			assert.Equal(t, tt.wantTaken, alloc.IsAllocated(ports[1]))
		})
	}
}

func TestReserveFixedServicePorts_OCIEvents(t *testing.T) {
	t.Parallel()

	assert.Equal(t, 8164, ocievents.DefaultPort)

	tests := []struct {
		name      string
		wantTaken bool
	}{
		{"port inside pool range", true},
		{"port outside pool range", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			alloc, port := fixedPortPool(t, tt.wantTaken, ocievents.DefaultPort)

			cli := CLI{OCIEvents: ocievents.Settings{Port: port}}
			reserveFixedServicePorts(t.Context(), slog.Default(), alloc, cli)

			assert.Equal(t, tt.wantTaken, alloc.IsAllocated(port))
		})
	}
}

func TestReserveFixedServicePorts_OCIFileStorage(t *testing.T) {
	t.Parallel()

	assert.Equal(t, 8171, ocifilestorage.DefaultPort)

	tests := []struct {
		name      string
		wantTaken bool
	}{
		{"port inside pool range", true},
		{"port outside pool range", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			alloc, port := fixedPortPool(t, tt.wantTaken, ocifilestorage.DefaultPort)

			settings := ocifilestorage.DefaultSettings()
			settings.Port = port
			cli := CLI{OCIFileStorage: settings}
			reserveFixedServicePorts(t.Context(), slog.Default(), alloc, cli)

			assert.Equal(t, tt.wantTaken, alloc.IsAllocated(port))
		})
	}
}

func TestOCIFileStorageEngineIgnoresGlobalSwitch(t *testing.T) {
	t.Parallel()

	tests := []struct {
		cli  *CLI
		name string
		want string
	}{
		{name: "default", want: ocifilestorage.EngineStub, cli: &CLI{OCIFileStorage: ocifilestorage.DefaultSettings()}},
		{
			name: "explicit",
			want: ocifilestorage.EngineNFS,
			cli:  &CLI{OCIFileStorage: ocifilestorage.Settings{Engine: ocifilestorage.EngineNFS}},
		},
		{
			name: "global-docker", want: ocifilestorage.EngineStub,
			cli: &CLI{
				OCIFileStorage: ocifilestorage.DefaultSettings(),
				engineModes:    map[string]string{"oci-filestorage-engine": "docker"},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.cli.GetOCIFileStorageEngine())
		})
	}
}

func TestReserveFixedServicePorts_OCILoadBalancer(t *testing.T) {
	t.Parallel()

	assert.Equal(t, 8165, ociloadbalancer.DefaultPort)

	tests := []struct {
		name      string
		wantTaken bool
	}{
		{"port inside pool range", true},
		{"port outside pool range", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			alloc, port := fixedPortPool(t, tt.wantTaken, ociloadbalancer.DefaultPort)

			cli := CLI{OCILoadBalancer: ociloadbalancer.Settings{Port: port}}
			reserveFixedServicePorts(t.Context(), slog.Default(), alloc, cli)

			assert.Equal(t, tt.wantTaken, alloc.IsAllocated(port))
		})
	}
}

func TestReserveFixedServicePorts_OCILoggingMonitoring(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		monitoring bool
		wantTaken  bool
	}{
		{"logging inside pool", false, true},
		{"logging outside pool", false, false},
		{"monitoring inside pool", true, true},
		{"monitoring outside pool", true, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			def, cli := ocilogging.DefaultPort, func(p int) CLI { return CLI{OCILogging: ocilogging.Settings{Port: p}} }
			if tt.monitoring {
				def, cli = ocimonitoring.DefaultPort, func(p int) CLI { return CLI{OCIMonitoring: ocimonitoring.Settings{Port: p}} }
			}

			alloc, port := fixedPortPool(t, tt.wantTaken, def)

			reserveFixedServicePorts(t.Context(), slog.Default(), alloc, cli(port))
			assert.Equal(t, tt.wantTaken, alloc.IsAllocated(port))
		})
	}
}

func TestReserveFixedServicePorts_OCIMySQL(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		wantTaken bool
	}{
		{"port inside pool range", true},
		{"port outside pool range", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			alloc, port := fixedPortPool(t, tt.wantTaken, ocimysqlbackend.DefaultPort)

			cli := CLI{OCIMySQL: ocimysqlbackend.Settings{Port: port}}
			reserveFixedServicePorts(t.Context(), slog.Default(), alloc, cli)

			assert.Equal(t, tt.wantTaken, alloc.IsAllocated(port))
		})
	}
}

func TestReserveFixedServicePorts_OCINoSQL(t *testing.T) {
	t.Parallel()

	assert.Equal(t, 8162, ocinosql.DefaultPort)

	tests := []struct {
		name      string
		wantTaken bool
	}{
		{"port inside pool range", true},
		{"port outside pool range", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			alloc, port := fixedPortPool(t, tt.wantTaken, ocinosql.DefaultPort)

			cli := CLI{OCINoSQL: ocinosql.Settings{Port: port}}
			reserveFixedServicePorts(t.Context(), slog.Default(), alloc, cli)

			assert.Equal(t, tt.wantTaken, alloc.IsAllocated(port))
		})
	}
}

func TestOCISettingsGetters(t *testing.T) {
	t.Parallel()

	tests := []struct {
		want [2]any
		got  func() [2]any
		name string
	}{
		{
			name: "api gateway",
			got: func() [2]any {
				c := CLI{OCIAPIGateway: ociapigateway.Settings{Port: 8163}}

				return [2]any{c.GetOCIAPIGatewaySettings().Port, nil}
			},
			want: [2]any{8163, nil},
		},
		{
			name: "artifacts",
			got: func() [2]any {
				c := CLI{OCIArtifacts: ociartifacts.Settings{Port: 8166}}

				return [2]any{c.GetOCIArtifactsSettings().Port, nil}
			},
			want: [2]any{8166, nil},
		},
		{
			name: "container instances",
			got: func() [2]any {
				c := CLI{OCIContainerInstances: ocicontainerinstances.Settings{Port: 8167, Engine: "docker"}}
				s := c.GetOCIContainerInstancesSettings()

				return [2]any{s.Port, s.Engine}
			},
			want: [2]any{8167, "docker"},
		},
		{
			name: "database",
			got: func() [2]any {
				c := CLI{OCIDatabase: ocidatabase.Settings{Port: 8170}}

				return [2]any{c.GetOCIDatabaseSettings().Port, nil}
			},
			want: [2]any{8170, nil},
		},
		{
			name: "dns",
			got: func() [2]any {
				c := CLI{OCIDNS: ocidns.Settings{Port: 8168, DNSPort: 8169}}
				s := c.GetOCIDNSSettings()

				return [2]any{s.Port, s.DNSPort}
			},
			want: [2]any{8168, 8169},
		},
		{
			name: "events",
			got: func() [2]any {
				c := CLI{OCIEvents: ocievents.Settings{Port: 8164}}

				return [2]any{c.GetOCIEventsSettings().Port, nil}
			},
			want: [2]any{8164, nil},
		},
		{
			name: "file storage",
			got: func() [2]any {
				c := CLI{OCIFileStorage: ocifilestorage.Settings{Port: 8171}}

				return [2]any{c.GetOCIFileStorageSettings().Port, nil}
			},
			want: [2]any{8171, nil},
		},
		{
			name: "load balancer",
			got: func() [2]any {
				c := CLI{OCILoadBalancer: ociloadbalancer.Settings{Port: 8165}}

				return [2]any{c.GetOCILoadBalancerSettings().Port, nil}
			},
			want: [2]any{8165, nil},
		},
		{
			name: "nosql",
			got: func() [2]any {
				c := CLI{OCINoSQL: ocinosql.Settings{Port: 8162}}

				return [2]any{c.GetOCINoSQLSettings().Port, nil}
			},
			want: [2]any{8162, nil},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.got())
		})
	}
}
