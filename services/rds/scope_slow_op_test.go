package rds_test

import (
	"context"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awscfg "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	rdssdk "github.com/aws/aws-sdk-go-v2/service/rds"
	"github.com/labstack/echo/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/awsmeta"
	"github.com/blackbirdworks/gopherstack/pkgs/config"
	"github.com/blackbirdworks/gopherstack/pkgs/container"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	"github.com/blackbirdworks/gopherstack/services/rds"
)

type blockingDumpRuntime struct {
	*fakeEngineRuntime

	started chan struct{}
	release chan struct{}
	once    sync.Once
	armed   atomic.Bool
}

func (r *blockingDumpRuntime) hold(cmd []string) {
	if r.armed.Load() && isDumpCmd(cmd) {
		r.once.Do(func() { close(r.started) })
		<-r.release
	}
}

func (r *blockingDumpRuntime) Exec(ctx context.Context, id string, cmd []string) (container.ExecResult, error) {
	r.hold(cmd)

	return r.fakeEngineRuntime.Exec(ctx, id, cmd)
}

func (r *blockingDumpRuntime) ExecEnv(
	ctx context.Context, id string, cmd, env []string,
) (container.ExecResult, error) {
	r.hold(cmd)

	return r.fakeEngineRuntime.ExecEnv(ctx, id, cmd, env)
}

func TestSlowEngineOperationDoesNotBlockUnrelatedRequests(t *testing.T) {
	t.Parallel()

	rt := &blockingDumpRuntime{
		fakeEngineRuntime: newFakeEngineRuntime(), started: make(chan struct{}), release: make(chan struct{}),
	}

	b := rds.NewInMemoryBackend("000000000000", config.DefaultRegion)
	t.Cleanup(b.Close)
	b.EnableEngine(rds.EngineConfig{
		Runtime: rt, StartTimeout: engineWait,
		Probe: func(context.Context, rds.EngineLogin) error { return nil },
	})

	e := echo.New()
	e.Pre(func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c *echo.Context) error {
			req := c.Request()
			c.SetRequest(req.WithContext(awsmeta.Set(req.Context(), awsmeta.FromRequest(req, config.DefaultRegion))))

			return next(c)
		}
	})
	registry := service.NewRegistry()
	require.NoError(t, registry.Register(rds.NewHandler(b)))
	e.Use(service.NewServiceRouter(registry).RouteHandler())

	srv := httptest.NewServer(e)
	t.Cleanup(srv.Close)

	client := func(acct string) *rdssdk.Client {
		cfg, err := awscfg.LoadDefaultConfig(t.Context(),
			awscfg.WithRegion(config.DefaultRegion),
			awscfg.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(acct, "x", "")),
		)
		require.NoError(t, err)

		return rdssdk.NewFromConfig(cfg, func(o *rdssdk.Options) { o.BaseEndpoint = aws.String(srv.URL) })
	}

	owner, guest := client(shareOwner), client(shareGuest)

	_, err := owner.CreateDBInstance(t.Context(), &rdssdk.CreateDBInstanceInput{
		DBInstanceIdentifier: aws.String("slow"), Engine: aws.String("postgres"),
		DBInstanceClass: aws.String("db.t3.micro"), MasterUsername: aws.String("admin"),
		MasterUserPassword: aws.String("Passw0rd!x"), AllocatedStorage: aws.Int32(20),
	})
	require.NoError(t, err)
	waitStatus(t, b, "slow", "available")

	var releaseOnce sync.Once

	release := func() { releaseOnce.Do(func() { close(rt.release) }) }
	t.Cleanup(release)

	rt.armed.Store(true)

	snapshotDone := make(chan error, 1)

	go func() {
		_, serr := owner.CreateDBSnapshot(t.Context(), &rdssdk.CreateDBSnapshotInput{
			DBInstanceIdentifier: aws.String("slow"), DBSnapshotIdentifier: aws.String("slow-snap"),
		})
		snapshotDone <- serr
	}()

	select {
	case <-rt.started:
	case serr := <-snapshotDone:
		t.Fatalf("the snapshot finished before the dump started: %v", serr)
	case <-time.After(30 * time.Second):
		t.Fatal("the dump never started")
	}

	created := make(chan error, 1)

	go func() {
		_, cerr := guest.CreateDBInstance(t.Context(), &rdssdk.CreateDBInstanceInput{
			DBInstanceIdentifier: aws.String("unrelated"), Engine: aws.String("postgres"),
			DBInstanceClass: aws.String("db.t3.micro"), MasterUsername: aws.String("admin"),
			MasterUserPassword: aws.String("Passw0rd!x"), AllocatedStorage: aws.Int32(20),
		})
		created <- cerr
	}()

	select {
	case cerr := <-created:
		require.NoError(t, cerr)
	case <-time.After(30 * time.Second):
		t.Error("an unrelated CreateDBInstance is blocked behind a slow engine operation")
	}

	release()
	assert.NoError(t, <-snapshotDone)
}
