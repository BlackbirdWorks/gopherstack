package ecs

import (
	"context"
	"errors"
	"net"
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
		} else {
			credBase := base
			if mode == networkModeHost {
				credBase = sdkCredentialsBase(base)
			}

			env = append(env, "AWS_CONTAINER_CREDENTIALS_FULL_URI="+credBase+credentialsPathPrefix+taskID)
		}
	}

	return env
}

func sdkAllowedCredentialHost(host string) bool {
	switch host {
	case LinkLocalHost, "169.254.170.23", "fd00:ec2::23":
		return true
	default:
		return false
	}
}

// sdkCredentialsBase rewrites a plain-HTTP endpoint host the AWS SDKs refuse for FULL_URI to loopback, which a
// host-network container shares with the emulator's host; other hosts and schemes pass through.
func sdkCredentialsBase(base string) string {
	u, err := url.Parse(base)
	if err != nil || u.Scheme != "http" || u.Hostname() == "" {
		return base
	}

	host := u.Hostname()
	if ip, perr := netip.ParseAddr(host); perr == nil {
		if ip.IsLoopback() || sdkAllowedCredentialHost(ip.String()) {
			return base
		}
	} else if host == "localhost" {
		return base
	}

	if port := u.Port(); port != "" {
		u.Host = net.JoinHostPort("127.0.0.1", port)
	} else {
		u.Host = "127.0.0.1"
	}

	return u.String()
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
