package ecs

import (
	"bytes"
	"context"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/gopherstack/pkgs/logger"
)

func TestHardwareNotes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		task *Task
		name string
		want []string
		cd   ContainerDefinition
	}{
		{name: "none", cd: ContainerDefinition{Name: "app"}, task: &Task{}},
		{
			name: "gpu",
			cd: ContainerDefinition{
				Name:                 "app",
				ResourceRequirements: []ResourceRequirement{{Type: "GPU", Value: "2"}},
			},
			task: &Task{},
			want: []string{"reserve 2 GPU(s) for container app"},
		},
		{
			name: "inference accelerator ignored",
			cd: ContainerDefinition{
				Name:                 "app",
				ResourceRequirements: []ResourceRequirement{{Type: "InferenceAccelerator", Value: "dev1"}},
			},
			task: &Task{},
		},
		{
			name: "ephemeral storage",
			cd:   ContainerDefinition{Name: "app"},
			task: &Task{EphemeralStorage: &EphemeralStorage{SizeInGiB: 50}},
			want: []string{"cap container app writable storage at 50 GiB"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, hardwareNotes(tt.cd, tt.task))
		})
	}
}

func TestWouldDoLogLines(t *testing.T) {
	t.Parallel()

	tests := []struct {
		run  func(ctx context.Context)
		name string
		want []string
	}{
		{
			name: "gpu and storage",
			run: func(ctx context.Context) {
				logHardwareNotes(ctx, ContainerDefinition{
					Name:                 "app",
					ResourceRequirements: []ResourceRequirement{{Type: "GPU", Value: "1"}},
				}, &Task{TaskArn: "t", EphemeralStorage: &EphemeralStorage{SizeInGiB: 30}})
			},
			want: []string{
				"would reserve 1 GPU(s) for container app",
				"would cap container app writable storage at 30 GiB",
			},
		},
		{
			name: "filesystem",
			run:  func(ctx context.Context) { logFilesystemNote(ctx, &Task{TaskArn: "t"}, "vol-1", "xfs") },
			want: []string{"would format the volume as xfs"},
		},
		{
			name: "no filesystem",
			run:  func(ctx context.Context) { logFilesystemNote(ctx, &Task{TaskArn: "t"}, "vol-1", "") },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var buf bytes.Buffer

			tt.run(logger.Save(t.Context(), slog.New(slog.NewTextHandler(&buf, nil))))

			if len(tt.want) == 0 {
				assert.Empty(t, buf.String())
			}

			for _, w := range tt.want {
				assert.Contains(t, buf.String(), w)
			}
		})
	}
}
