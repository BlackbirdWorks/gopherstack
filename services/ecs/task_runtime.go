package ecs

import (
	"cmp"
	"context"
	"errors"
	"net/netip"
	"net/url"
	"strings"
	"time"

	"github.com/blackbirdworks/gopherstack/pkgs/logger"
)

const (
	ecsTasksServicePrincipal = "ecs-tasks.amazonaws.com"

	credentialsPathPrefix = "/_gopherstack/ecs/credentials/" //nolint:gosec // URL path, not a credential
	metadataPathPrefix    = "/_gopherstack/ecs/metadata/"

	// LinkLocalHost is the address real ECS serves task credentials and metadata on.
	LinkLocalHost = "169.254.170.2"
)

// ErrTaskCredentialsUnavailable is returned when a task has no role or no issuer is wired.
var ErrTaskCredentialsUnavailable = errors.New("task role credentials unavailable")

// RoleCredentials are temporary credentials for a task role.
type RoleCredentials struct {
	Expires         time.Time
	AccessKeyID     string
	SecretAccessKey string
	SessionToken    string
}

// RoleCredentialIssuer mints task-role credentials for a task container.
type RoleCredentialIssuer interface {
	IssueTaskCredentials(roleArn, sessionName string) (RoleCredentials, error)
}

// LinkLocal makes LinkLocalHost reachable from task containers.
type LinkLocal interface {
	Active(ctx context.Context) bool
	Attach(ctx context.Context, containerID, owner string) error
}

// SetLinkLocal routes task credentials and metadata through LinkLocalHost when l is active.
func (b *InMemoryBackend) SetLinkLocal(l LinkLocal) {
	b.mu.Lock("SetLinkLocal")
	defer b.mu.Unlock()

	b.linkLocal = l
}

func (b *InMemoryBackend) activeLinkLocal() LinkLocal {
	b.mu.RLock("activeLinkLocal")
	l := b.linkLocal
	b.mu.RUnlock()

	if l == nil || !l.Active(context.Background()) {
		return nil
	}

	return l
}

// attachLinkLocal joins a freshly created task container to the link-local network.
func (b *InMemoryBackend) attachLinkLocal(ctx context.Context, containerID string) error {
	l := b.activeLinkLocal()
	if l == nil {
		return nil
	}

	return l.Attach(ctx, containerID, "")
}

// TaskServicePrincipal is the service principal a task role must trust.
func TaskServicePrincipal() string { return ecsTasksServicePrincipal }

// SetRoleCredentialIssuer wires STS-backed task-role credentials into task containers.
func (b *InMemoryBackend) SetRoleCredentialIssuer(i RoleCredentialIssuer) {
	b.mu.Lock("SetRoleCredentialIssuer")
	defer b.mu.Unlock()

	b.credIssuer = i
}

// SetEndpointURL sets the base URL task containers use to reach this server.
func (b *InMemoryBackend) SetEndpointURL(u string) {
	b.mu.Lock("SetEndpointURL")
	defer b.mu.Unlock()

	b.endpointURL = u
}

// EndpointURL returns the base URL task containers use to reach this server.
func (b *InMemoryBackend) EndpointURL() string {
	b.mu.RLock("EndpointURL")
	defer b.mu.RUnlock()

	return b.endpointURL
}

// taskEnvRunner is implemented by runners that launch real containers and can
// take their ECS runtime environment from the backend.
type taskEnvRunner interface {
	SetTaskEnvProvider(fn func(task *Task, containerName string) []string)
}

// containerAttachRunner is implemented by runners that can join created containers to extra networks.
type containerAttachRunner interface {
	SetContainerAttacher(fn func(ctx context.Context, containerID string) error)
}

func executionEnvFor(launchType string) string {
	if launchType == launchTypeFargate {
		return "AWS_ECS_FARGATE"
	}

	return "AWS_ECS_EC2"
}

// containerRuntimeEnv is the environment ECS injects into a task container:
// region, execution env, the emulator endpoint, the task-role credentials URI
// and the task metadata v4 URI.
func (b *InMemoryBackend) containerRuntimeEnv(task *Task, containerName string) []string {
	b.mu.RLock("containerRuntimeEnv")
	endpoint := b.endpointURL
	issuer := b.credIssuer
	hostBase := strings.TrimSuffix(b.hostCredentialsBase, "/")
	b.mu.RUnlock()

	env := []string{
		"AWS_REGION=" + b.region,
		"AWS_DEFAULT_REGION=" + b.region,
		"AWS_EXECUTION_ENV=" + executionEnvFor(task.LaunchType),
	}

	if endpoint == "" {
		return env
	}

	base := strings.TrimSuffix(endpoint, "/")
	mode := b.taskNetworkModeOf(task)
	if mode == networkModeNone {
		return env
	}

	taskID := taskIDFromARN(task.TaskArn)
	metaBase := base

	linkLocal := mode != networkModeHost && b.activeLinkLocal() != nil
	if linkLocal {
		metaBase = "http://" + LinkLocalHost
	}

	env = append(env,
		"AWS_ENDPOINT_URL="+base,
		"ECS_CONTAINER_METADATA_URI_V4="+metaBase+metadataPathPrefix+taskID+"/"+containerName,
	)

	if issuer != nil && task.TaskRoleArn != "" {
		if linkLocal {
			env = append(env, "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI="+credentialsPathPrefix+taskID)
		} else if credBase, ok := fullURIBase(mode, base, hostBase); ok {
			env = append(env, "AWS_CONTAINER_CREDENTIALS_FULL_URI="+credBase+credentialsPathPrefix+taskID)
		} else {
			logger.Load(context.Background()).Warn("ecs: host-network task gets no task-role credentials: "+
				"the server is not reachable on the task's loopback", "task", task.TaskArn)
		}
	}

	return env
}

// fullURIBase picks the FULL_URI base for a task; host-network tasks must reach the server on their own loopback.
func fullURIBase(mode, base, hostBase string) (string, bool) {
	if mode != networkModeHost {
		return base, true
	}

	credBase := cmp.Or(hostBase, base)

	return credBase, sdkAcceptsCredentialsBase(credBase)
}

// sdkAcceptsCredentialsBase reports whether the AWS SDKs accept base as a plain-HTTP FULL_URI host: loopback or
// the ECS/EKS credential addresses; https is not host-checked.
func sdkAcceptsCredentialsBase(base string) bool {
	u, err := url.Parse(base)
	if err != nil || u.Hostname() == "" {
		return false
	}

	if u.Scheme != "http" {
		return true
	}

	host := u.Hostname()
	if host == "localhost" {
		return true
	}

	ip, err := netip.ParseAddr(host)
	if err != nil {
		return false
	}

	return ip.IsLoopback() || host == LinkLocalHost || host == "169.254.170.23" || host == "fd00:ec2::23"
}

// SetHostCredentialsBase sets the SDK-accepted base URL a host-network task uses for task-role credentials; leave
// it empty when the task's network namespace cannot reach the server on loopback.
func (b *InMemoryBackend) SetHostCredentialsBase(u string) {
	b.mu.Lock("SetHostCredentialsBase")
	defer b.mu.Unlock()

	b.hostCredentialsBase = u
}

// taskNetworkModeOf is the networkMode of the task's definition; unknown definitions count as bridge.
func (b *InMemoryBackend) taskNetworkModeOf(task *Task) string {
	b.mu.RLock("taskNetworkModeOf")
	defer b.mu.RUnlock()

	td, err := b.findTaskDefinitionLocked(task.TaskDefinitionArn)
	if err != nil {
		return networkModeBridge
	}

	return taskNetworkMode(td)
}

// issueTaskCredentials mints credentials for the task's role; the session name is the task ID.
func (b *InMemoryBackend) issueTaskCredentials(task Task) (RoleCredentials, error) {
	b.mu.RLock("issueTaskCredentials")
	issuer := b.credIssuer
	b.mu.RUnlock()

	if issuer == nil || task.TaskRoleArn == "" {
		return RoleCredentials{}, ErrTaskCredentialsUnavailable
	}

	creds, err := issuer.IssueTaskCredentials(task.TaskRoleArn, taskIDFromARN(task.TaskArn))
	if err != nil {
		logger.Load(context.Background()).Warn("ecs: task role credentials unavailable",
			"task", task.TaskArn, "role", task.TaskRoleArn, "error", err)

		return RoleCredentials{}, err
	}

	return creds, nil
}
