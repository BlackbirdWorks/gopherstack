package ecs

import (
	"context"

	corev1 "k8s.io/api/core/v1"

	"github.com/blackbirdworks/gopherstack/pkgs/container"
	"github.com/blackbirdworks/gopherstack/pkgs/logger"
)

// AdoptTask takes over the Pod a crashed gopherstack left running for task. A Pod that is gone, finished or no
// longer matches the task definition is deleted and false is returned.
func (r *k8sRunner) AdoptTask(ctx context.Context, task *Task, td *TaskDefinition) bool {
	claim := r.claim
	if claim == nil {
		claim = container.ClaimOrphan
	}

	oc, hit := claim("ecs", ecsResourceKey(task.TaskArn, ""))
	if !hit {
		return false
	}

	secrets := []string{oc.ID, container.PullSecretName(oc.ID)}

	containers, ok := r.adoptablePod(ctx, oc.ID, td)
	if !ok {
		r.deletePodQuietly(oc.ID, secrets...)

		return false
	}

	pod, err := r.cluster.GetPod(ctx, oc.ID)
	if err != nil {
		r.deletePodQuietly(oc.ID, secrets...)

		return false
	}

	r.adopt(task, containers, secrets, oc.ID, pod)

	logger.Load(ctx).InfoContext(ctx, "ecs: adopted task pod from an earlier run", "task", task.TaskArn, "pod", oc.ID)

	return true
}

func (r *k8sRunner) adoptablePod(ctx context.Context, name string, td *TaskDefinition) ([]k8sContainer, bool) {
	pod, err := r.cluster.GetPod(ctx, name)
	if err != nil || (pod.Status.Phase != corev1.PodRunning && pod.Status.Phase != corev1.PodPending) {
		return nil, false
	}

	order, err := orderContainers(td.ContainerDefinitions)
	if err != nil {
		return nil, false
	}

	sorted := make([]ContainerDefinition, len(order))
	for pos, i := range order {
		sorted[pos] = td.ContainerDefinitions[i]
	}

	containers, err := k8sContainersFor(td, sorted)
	if err != nil {
		return nil, false
	}

	for _, c := range containers {
		if !podHasContainer(pod, c) {
			return nil, false
		}
	}

	return containers, true
}

func podHasContainer(pod *corev1.Pod, c k8sContainer) bool {
	list := pod.Spec.Containers
	if c.init {
		list = pod.Spec.InitContainers
	}

	for _, pc := range list {
		if pc.Name == c.name && pc.Image == c.def.Image {
			return true
		}
	}

	return false
}
