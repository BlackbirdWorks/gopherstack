package app

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/labstack/echo/v5"

	wiringcompute "github.com/blackbirdworks/gopherstack/internal/wiring/compute"
	"github.com/blackbirdworks/gopherstack/pkgs/container"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	ec2backend "github.com/blackbirdworks/gopherstack/services/ec2"
	ecsbackend "github.com/blackbirdworks/gopherstack/services/ecs"
	efsbackend "github.com/blackbirdworks/gopherstack/services/efs"
	ebbackend "github.com/blackbirdworks/gopherstack/services/eventbridge"
	s3backend "github.com/blackbirdworks/gopherstack/services/s3"
	smbackend "github.com/blackbirdworks/gopherstack/services/secretsmanager"
	ssmbackend "github.com/blackbirdworks/gopherstack/services/ssm"
	stsbackend "github.com/blackbirdworks/gopherstack/services/sts"
)

var (
	errECSSTSUnavailable     = errors.New("sts backend unavailable")
	errECSSecretsUnavailable = errors.New("secrets backend unavailable")
	errECSSSMUnavailable     = errors.New("ssm backend unavailable")
	errECSS3Unavailable      = errors.New("s3 backend unavailable")
	errECSEC2Unavailable     = errors.New("ec2 backend unavailable")
)

// ecsSecrets adapts Secrets Manager and SSM to ecs.SecretsResolver, resolved at call time.
type ecsSecrets struct {
	byName map[string]service.Registerable
}

func (a *ecsSecrets) SecretString(
	ctx context.Context,
	region, secretID, versionStage, versionID string,
) (string, error) {
	h, ok := a.byName["SecretsManager"].(*smbackend.Handler)
	if !ok {
		return "", errECSSecretsUnavailable
	}

	bk, ok := h.Backend.(*smbackend.InMemoryBackend)
	if !ok {
		return "", errECSSecretsUnavailable
	}

	out, err := bk.GetSecretValue(smbackend.WithRegion(ctx, region), &smbackend.GetSecretValueInput{
		SecretID: secretID, VersionStage: versionStage, VersionID: versionID,
	})
	if err != nil {
		return "", err
	}

	return out.SecretString, nil
}

func (a *ecsSecrets) ParameterValue(ctx context.Context, region, name string) (string, error) {
	h, ok := a.byName["SSM"].(*ssmbackend.Handler)
	if !ok {
		return "", errECSSecretsUnavailable
	}

	bk, ok := h.Backend.(*ssmbackend.InMemoryBackend)
	if !ok {
		return "", errECSSecretsUnavailable
	}

	out, err := bk.GetParameter(ssmbackend.WithRegion(ctx, region), &ssmbackend.GetParameterInput{
		Name: name, WithDecryption: true,
	})
	if err != nil {
		return "", err
	}

	return out.Parameter.Value, nil
}

// ecsEnvFiles adapts S3 to ecs.EnvFileStore, resolved at call time.
type ecsEnvFiles struct {
	byName map[string]service.Registerable
}

func (a *ecsEnvFiles) ObjectBytes(ctx context.Context, bucket, key string) ([]byte, error) {
	h, ok := a.byName["S3"].(*s3backend.S3Handler)
	if !ok {
		return nil, errECSS3Unavailable
	}

	bk, ok := h.Backend.(*s3backend.InMemoryBackend)
	if !ok {
		return nil, errECSS3Unavailable
	}

	out, err := bk.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		return nil, err
	}

	defer out.Body.Close()

	return io.ReadAll(out.Body)
}

// PutObject stores an ECS Exec session transcript in S3.
func (a *ecsEnvFiles) PutObject(ctx context.Context, bucket, key string, body []byte) error {
	h, ok := a.byName["S3"].(*s3backend.S3Handler)
	if !ok {
		return errECSS3Unavailable
	}

	bk, ok := h.Backend.(*s3backend.InMemoryBackend)
	if !ok {
		return errECSS3Unavailable
	}

	_, err := bk.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader(body),
	})

	return err
}

// ecsEventPublisher puts ECS state-change events on the default bus. EventBridge
// is resolved at call time, never captured in Provider.Init.
type ecsEventPublisher struct {
	byName map[string]service.Registerable
}

func (p *ecsEventPublisher) PublishEvent(
	ctx context.Context, source, detailType string, resources []string, detail string,
) {
	h, ok := p.byName["EventBridge"].(*ebbackend.Handler)
	if !ok {
		return
	}

	bk, ok := h.Backend.(*ebbackend.InMemoryBackend)
	if !ok {
		return
	}

	_, _ = bk.PutEvents(ctx, []ebbackend.EventEntry{
		{Source: source, DetailType: detailType, Detail: detail, Resources: resources},
	})
}

// ecsTaskCredentials adapts STS to ecs.RoleCredentialIssuer.
type ecsTaskCredentials struct {
	byName map[string]service.Registerable
}

func (a *ecsTaskCredentials) IssueTaskCredentials(roleArn, sessionName string) (ecsbackend.RoleCredentials, error) {
	stsH, ok := a.byName["STS"].(*stsbackend.Handler)
	if !ok {
		return ecsbackend.RoleCredentials{}, errECSSTSUnavailable
	}

	stsBk, ok := stsH.Backend.(*stsbackend.InMemoryBackend)
	if !ok {
		return ecsbackend.RoleCredentials{}, errECSSTSUnavailable
	}

	out, err := stsBk.AssumeRoleForService(ecsbackend.TaskServicePrincipal(), roleArn, sessionName)
	if err != nil {
		return ecsbackend.RoleCredentials{}, err
	}

	c := out.AssumeRoleResult.Credentials

	exp, err := time.Parse(time.RFC3339, c.Expiration)
	if err != nil {
		return ecsbackend.RoleCredentials{}, err
	}

	return ecsbackend.RoleCredentials{
		AccessKeyID: c.AccessKeyID, SecretAccessKey: c.SecretAccessKey, SessionToken: c.SessionToken, Expires: exp,
	}, nil
}

// wireECSRuntime gives ECS the default-bus publisher, task-role credential
// issuer and the emulator endpoint injected into task containers.
func wireECSRuntime(cli *CLI, byName map[string]service.Registerable) {
	bk := wiringcompute.ECSBackendOf(byName)
	if bk == nil {
		return
	}

	bk.SetEventPublisher(&ecsEventPublisher{byName: byName})
	bk.SetRoleCredentialIssuer(&ecsTaskCredentials{byName: byName})
	bk.SetSecretsResolver(&ecsSecrets{byName: byName})
	bk.SetEFSResolver(&ecsEFS{byName: byName})
	bk.SetEBSProvisioner(&ecsEBS{byName: byName})
	bk.SetEnvFileStore(&ecsEnvFiles{byName: byName})
	bk.SetExecTranscriptStore(&ecsEnvFiles{byName: byName})
	bk.SetExecSessionStarter(&ecsExecSessions{byName: byName})

	if cli != nil && cli.Port != "" {
		bk.SetEndpointURL(lambdaEndpointURL(cli.Lambda.DockerHost, cli.Port))

		if os.Getenv("CONTAINER_RUNTIME") != string(container.RuntimeKubernetes) {
			bk.SetHostCredentialsBase(hostCredentialsBase(cli.Network.Host, cli.Port))
		}
	}
}

// hostCredentialsBase is the URL a host-network task reaches this server on: loopback for a wildcard listener,
// otherwise the listener's own address.
func hostCredentialsBase(listenHost, port string) string {
	host := listenHost
	if ip, err := netip.ParseAddr(listenHost); listenHost == "" || (err == nil && ip.IsUnspecified()) {
		host = "127.0.0.1"
	}

	return "http://" + net.JoinHostPort(host, strings.TrimPrefix(port, ":"))
}

// registerECSTaskEndpoints serves the task-role credentials and task metadata v4 endpoints.
func registerECSTaskEndpoints(e *echo.Echo, services []service.Registerable) {
	for _, svc := range services {
		h, ok := svc.(*ecsbackend.Handler)
		if !ok {
			continue
		}

		e.GET("/_gopherstack/ecs/credentials/:task", h.ServeTaskCredentials)
		e.GET("/_gopherstack/ecs/metadata/:task/:container", h.ServeTaskMetadata)
		e.GET("/_gopherstack/ecs/metadata/:task/:container/*", h.ServeTaskMetadata)
	}
}

// ecsExecSessions adapts SSM Session Manager data channels to ecs.ExecSessionStarter.
type ecsExecSessions struct {
	byName map[string]service.Registerable
	once   sync.Once
}

func (a *ecsExecSessions) StartExecSession(
	ctx context.Context, req ecsbackend.ExecSessionRequest,
) (ecsbackend.ExecSessionGrant, error) {
	h, ok := a.byName["SSM"].(*ssmbackend.Handler)
	if !ok {
		return ecsbackend.ExecSessionGrant{}, errECSSSMUnavailable
	}

	bk, ok := h.Backend.(*ssmbackend.InMemoryBackend)
	if !ok {
		return ecsbackend.ExecSessionGrant{}, errECSSSMUnavailable
	}

	a.once.Do(func() {
		if bk.ShellsEnabled() {
			return
		}

		if shells, err := newECSShellOpener(); err == nil {
			bk.SetShellOpener(shells)
		}
	})

	out, err := bk.StartContainerSession(ssmbackend.WithRegion(ctx, req.Region), ssmbackend.ContainerSessionInput{
		Target: req.Target, ContainerID: req.ContainerID, Command: req.Command, StreamBase: req.StreamBase,
		OnEnd: req.OnEnd,
	})
	if err != nil {
		return ecsbackend.ExecSessionGrant{}, err
	}

	return ecsbackend.ExecSessionGrant{
		SessionID: out.SessionID, StreamURL: out.StreamURL, TokenValue: out.TokenValue,
	}, nil
}

// ecsEFS adapts EFS to ecs.EFSResolver; the EFS backend is resolved at call time.
type ecsEFS struct {
	byName map[string]service.Registerable
}

func (a *ecsEFS) ResolveVolume(
	_ context.Context, region, fsID, accessPointID, rootDirectory string,
) (ecsbackend.EFSVolumeMount, error) {
	h, ok := a.byName["EFS"].(*efsbackend.Handler)
	if !ok {
		return ecsbackend.EFSVolumeMount{}, errLambdaEFSUnavailable
	}

	if region == "" {
		region = h.Backend.Region()
	}

	m, err := h.Backend.ResolveVolumeMount(region, fsID, accessPointID, rootDirectory)
	if err != nil {
		return ecsbackend.EFSVolumeMount{}, err
	}

	return ecsbackend.EFSVolumeMount{
		HostDir: m.HostDir, UID: m.UID, GID: m.GID, SecondaryGIDs: m.SecondaryGIDs, HasPosixUser: m.HasPosixUser,
	}, nil
}

// newECSShellOpener opens ECS Exec sessions through pods/exec on the kubernetes runtime, else the docker daemon.
func newECSShellOpener() (ssmbackend.ShellOpener, error) {
	if os.Getenv("CONTAINER_RUNTIME") != string(container.RuntimeKubernetes) {
		return ssmbackend.NewDockerShellOpener()
	}

	rt, err := container.NewRuntime(container.Config{Runtime: container.RuntimeKubernetes})
	if err != nil {
		return nil, fmt.Errorf("kubernetes runtime for ECS Exec: %w", err)
	}

	k, ok := rt.(*container.KubernetesRuntime)
	if !ok {
		return nil, fmt.Errorf("%w: %T", container.ErrUnknownRuntime, rt)
	}

	return ssmbackend.NewKubernetesShellOpener(k), nil
}

// ecsEBS adapts the EC2 backend to ecs.EBSProvisioner, resolved at call time.
type ecsEBS struct {
	byName map[string]service.Registerable
}

func (a *ecsEBS) backend(region string) (*ec2backend.InMemoryBackend, error) {
	h, ok := a.byName["EC2"].(*ec2backend.Handler)
	if !ok {
		return nil, errECSEC2Unavailable
	}

	bk, ok := h.BackendFor(region).(*ec2backend.InMemoryBackend)
	if !ok {
		return nil, errECSEC2Unavailable
	}

	return bk, nil
}

func (a *ecsEBS) CreateTaskVolume(spec ecsbackend.EBSVolumeSpec) (string, error) {
	bk, err := a.backend(spec.Region)
	if err != nil {
		return "", err
	}

	vol, err := bk.CreateVolume("", spec.VolumeType, spec.SizeInGiB, spec.SnapshotID, spec.VolumeInitializationRate)
	if err != nil {
		return "", err
	}

	fail := func(err error) (string, error) {
		_ = bk.DeleteVolume(vol.ID)

		return "", err
	}

	if spec.Encrypted != nil && *spec.Encrypted {
		if err = bk.SetVolumeEncryption(vol.ID, true, spec.KMSKeyID); err != nil {
			return fail(err)
		}
	}

	if spec.Iops > 0 || spec.Throughput > 0 {
		if err = bk.SetVolumePerformance(vol.ID, spec.Iops, spec.Throughput); err != nil {
			return fail(err)
		}
	}

	if len(spec.Tags) > 0 {
		tags := make(map[string]string, len(spec.Tags))
		for _, t := range spec.Tags {
			tags[t.Key] = t.Value
		}

		if err = bk.CreateTags([]string{vol.ID}, tags); err != nil {
			return fail(err)
		}
	}

	return vol.ID, nil
}

func (a *ecsEBS) DeleteTaskVolume(region, volumeID string) error {
	bk, err := a.backend(region)
	if err != nil {
		return err
	}

	return bk.DeleteVolume(volumeID)
}
