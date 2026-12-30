package ecs_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/ecs"
)

func TestInventoryResources_DaemonTaskDefinition(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		tags       []ecs.Tag
		wantTagged bool
	}{
		{name: "untagged_daemon_task_definition", tags: nil, wantTagged: false},
		{name: "tagged_daemon_task_definition", tags: []ecs.Tag{{Key: "team", Value: "emu"}}, wantTagged: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := ecs.NewInMemoryBackend("000000000000", "us-east-1", ecs.NewNoopRunner())

			td, err := b.RegisterDaemonTaskDefinition(ecs.RegisterDaemonTaskDefinitionInput{
				Family:               "daemon-fam",
				ContainerDefinitions: []ecs.DaemonContainerDefinition{{Name: "agent", Image: "agent:1"}},
				Tags:                 tt.tags,
			})
			require.NoError(t, err)

			inventory := map[string]bool{}
			for _, e := range b.InventoryResources() {
				inventory[e.ARN] = true
			}

			tagged := map[string]bool{}
			for _, e := range b.TaggedResources() {
				tagged[e.ARN] = true
			}

			assert.True(t, inventory[td.DaemonTaskDefinitionArn])
			assert.Equal(t, tt.wantTagged, tagged[td.DaemonTaskDefinitionArn])
		})
	}
}

func TestInventoryResources_ExpressGatewayService(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		tags       []ecs.Tag
		wantTagged bool
	}{
		{name: "untagged_express_gateway_service", tags: nil, wantTagged: false},
		{name: "tagged_express_gateway_service", tags: []ecs.Tag{{Key: "team", Value: "emu"}}, wantTagged: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := ecs.NewInMemoryBackend("000000000000", "us-east-1", ecs.NewNoopRunner())

			svc, err := b.CreateExpressGatewayService(ecs.CreateExpressGatewayServiceInput{
				InfrastructureRoleArn: "arn:aws:iam::000000000000:role/infra",
				ExecutionRoleArn:      "arn:aws:iam::000000000000:role/exec",
				PrimaryContainer:      &ecs.ExpressGatewayContainer{Image: "nginx"},
				Tags:                  tt.tags,
			})
			require.NoError(t, err)

			inventory := map[string]bool{}
			for _, e := range b.InventoryResources() {
				inventory[e.ARN] = true
			}

			tagged := map[string]bool{}
			for _, e := range b.TaggedResources() {
				tagged[e.ARN] = true
			}

			assert.True(t, inventory[svc.ServiceArn])
			assert.Equal(t, tt.wantTagged, tagged[svc.ServiceArn])
		})
	}
}

func TestInventoryResources_Daemon(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		tags       []ecs.Tag
		postTag    []ecs.Tag
		wantTagged bool
	}{
		{name: "untagged_daemon", wantTagged: false},
		{name: "tagged_daemon", tags: []ecs.Tag{{Key: "team", Value: "emu"}}, wantTagged: true},
		{name: "tagged_after_create", postTag: []ecs.Tag{{Key: "team", Value: "emu"}}, wantTagged: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b := ecs.NewInMemoryBackend("000000000000", "us-east-1", ecs.NewNoopRunner())

			td, err := b.RegisterDaemonTaskDefinition(ecs.RegisterDaemonTaskDefinitionInput{
				Family:               "daemon-fam",
				ContainerDefinitions: []ecs.DaemonContainerDefinition{{Name: "agent", Image: "agent:1"}},
			})
			require.NoError(t, err)

			d, err := b.CreateDaemon(ecs.CreateDaemonInput{
				DaemonName:              "d1",
				DaemonTaskDefinitionArn: td.DaemonTaskDefinitionArn,
				CapacityProviderArns:    []string{"cp"},
				Tags:                    tt.tags,
			})
			require.NoError(t, err)

			if len(tt.postTag) > 0 {
				require.NoError(t, b.TagResource(d.DaemonArn, tt.postTag))
			}

			inventory := map[string]bool{}
			for _, e := range b.InventoryResources() {
				inventory[e.ARN] = true
			}

			tagged := map[string]bool{}
			for _, e := range b.TaggedResources() {
				tagged[e.ARN] = true
			}

			assert.True(t, inventory[d.DaemonArn])
			assert.Equal(t, tt.wantTagged, tagged[d.DaemonArn])

			if len(tt.postTag) > 0 {
				got, descErr := b.DescribeDaemon(d.DaemonArn)
				require.NoError(t, descErr)
				assert.Equal(t, tt.postTag, got.Tags)
			}
		})
	}
}
