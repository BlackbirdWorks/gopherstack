package ecs

import (
	"context"
	"fmt"

	"github.com/blackbirdworks/gopherstack/pkgs/logger"
)

const resourceTypeGPU = "GPU"

// hardwareNotes lists the GPU and disk-quota requests Docker cannot honour without matching host hardware.
func hardwareNotes(cd ContainerDefinition, task *Task) []string {
	var notes []string

	for _, rr := range cd.ResourceRequirements {
		if rr.Type == resourceTypeGPU {
			notes = append(notes, fmt.Sprintf("reserve %s GPU(s) for container %s", rr.Value, cd.Name))
		}
	}

	if task != nil && task.EphemeralStorage != nil && task.EphemeralStorage.SizeInGiB > 0 {
		notes = append(notes, fmt.Sprintf(
			"cap container %s writable storage at %d GiB", cd.Name, task.EphemeralStorage.SizeInGiB,
		))
	}

	return notes
}

func logHardwareNotes(ctx context.Context, cd ContainerDefinition, task *Task) {
	for _, note := range hardwareNotes(cd, task) {
		logger.Load(ctx).InfoContext(ctx, "ECS docker runtime: would "+note, "task", task.TaskArn)
	}
}
