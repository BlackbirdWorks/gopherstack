package ec2_test

import (
	"errors"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awscfg "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	ec2sdk "github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/aws/smithy-go"
	"github.com/labstack/echo/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/awsmeta"
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	"github.com/blackbirdworks/gopherstack/services/ec2"
)

const (
	scopeAccountA = "111111111111"
	scopeAccountB = "222222222222"
)

func newAccountEC2Client(t *testing.T, h *ec2.Handler, account string) *ec2sdk.Client {
	t.Helper()

	e := echo.New()
	e.Use(func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c *echo.Context) error {
			req := c.Request()
			if acct, ok := awsmeta.AccountFromAccessKey(accessKeyOf(req.Header.Get("Authorization"))); ok {
				c.SetRequest(req.WithContext(awsmeta.Set(req.Context(), &awsmeta.Metadata{
					Account: acct, Region: "us-east-1", Partition: awsmeta.DefaultPartition,
				})))
			}

			return next(c)
		}
	})

	registry := service.NewRegistry()
	require.NoError(t, registry.Register(h))
	e.Use(service.NewServiceRouter(registry).RouteHandler())

	srv := httptest.NewServer(e)
	t.Cleanup(srv.Close)

	cfg, err := awscfg.LoadDefaultConfig(t.Context(), awscfg.WithRegion("us-east-1"),
		awscfg.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(account, "secret", "")))
	require.NoError(t, err)

	return ec2sdk.NewFromConfig(cfg, func(o *ec2sdk.Options) { o.BaseEndpoint = aws.String(srv.URL) })
}

func accessKeyOf(auth string) string {
	_, rest, _ := strings.Cut(auth, "Credential=")
	key, _, _ := strings.Cut(rest, "/")

	return key
}

func TestInstanceAndVolumeAccountScope(t *testing.T) {
	t.Parallel()

	h := ec2.NewHandler(ec2.NewInMemoryBackend("000000000000", "us-east-1"))
	a := newAccountEC2Client(t, h, scopeAccountA)
	b := newAccountEC2Client(t, h, scopeAccountB)

	imgs, err := a.DescribeImages(t.Context(), &ec2sdk.DescribeImagesInput{})
	require.NoError(t, err)
	require.NotEmpty(t, imgs.Images)

	run, err := a.RunInstances(t.Context(), &ec2sdk.RunInstancesInput{
		ImageId: imgs.Images[0].ImageId, InstanceType: ec2types.InstanceTypeT3Micro,
		MinCount: aws.Int32(1), MaxCount: aws.Int32(1),
	})
	require.NoError(t, err)

	instanceID := aws.ToString(run.Instances[0].InstanceId)

	vol, err := a.CreateVolume(t.Context(), &ec2sdk.CreateVolumeInput{
		AvailabilityZone: aws.String("us-east-1a"), Size: aws.Int32(8),
	})
	require.NoError(t, err)

	volumeID := aws.ToString(vol.VolumeId)

	notFound := func(t *testing.T, err error, code string) {
		t.Helper()

		apiErr, ok := errors.AsType[smithy.APIError](err)
		require.True(t, ok, "%v", err)
		assert.Equal(t, code, apiErr.ErrorCode())
	}

	tests := []struct {
		call func() error
		name string
		code string
	}{
		{name: "owner describes instance", call: func() error {
			_, e := a.DescribeInstances(t.Context(), &ec2sdk.DescribeInstancesInput{InstanceIds: []string{instanceID}})

			return e
		}},
		{name: "other describes instance by id", code: "InvalidInstanceID.NotFound", call: func() error {
			_, e := b.DescribeInstances(t.Context(), &ec2sdk.DescribeInstancesInput{InstanceIds: []string{instanceID}})

			return e
		}},
		{name: "other terminates instance", code: "InvalidInstanceID.NotFound", call: func() error {
			_, e := b.TerminateInstances(
				t.Context(),
				&ec2sdk.TerminateInstancesInput{InstanceIds: []string{instanceID}},
			)

			return e
		}},
		{name: "other describes volume by id", code: "InvalidVolume.NotFound", call: func() error {
			_, e := b.DescribeVolumes(t.Context(), &ec2sdk.DescribeVolumesInput{VolumeIds: []string{volumeID}})

			return e
		}},
		{name: "other deletes volume", code: "InvalidVolume.NotFound", call: func() error {
			_, e := b.DeleteVolume(t.Context(), &ec2sdk.DeleteVolumeInput{VolumeId: aws.String(volumeID)})

			return e
		}},
		{name: "other attaches volume", code: "InvalidInstanceID.NotFound", call: func() error {
			_, e := b.AttachVolume(t.Context(), &ec2sdk.AttachVolumeInput{
				VolumeId: aws.String(volumeID), InstanceId: aws.String(instanceID), Device: aws.String("/dev/sdf"),
			})

			return e
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			callErr := tt.call()
			if tt.code == "" {
				require.NoError(t, callErr)

				return
			}

			notFound(t, callErr, tt.code)
		})
	}

	t.Run("lists show only own", func(t *testing.T) {
		t.Parallel()

		insts, listErr := b.DescribeInstances(t.Context(), &ec2sdk.DescribeInstancesInput{})
		require.NoError(t, listErr)

		for _, r := range insts.Reservations {
			for _, i := range r.Instances {
				assert.NotEqual(t, instanceID, aws.ToString(i.InstanceId))
			}
		}

		vols, listErr := b.DescribeVolumes(t.Context(), &ec2sdk.DescribeVolumesInput{})
		require.NoError(t, listErr)

		for _, v := range vols.Volumes {
			assert.NotEqual(t, volumeID, aws.ToString(v.VolumeId))
		}

		own, listErr := a.DescribeVolumes(t.Context(), &ec2sdk.DescribeVolumesInput{})
		require.NoError(t, listErr)
		assert.Len(t, own.Volumes, 2)
	})
}
