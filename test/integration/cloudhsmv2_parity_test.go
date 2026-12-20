package integration_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	sdk "github.com/aws/aws-sdk-go-v2/service/cloudhsmv2"
	"github.com/aws/aws-sdk-go-v2/service/cloudhsmv2/types"
	ec2sdk "github.com/aws/aws-sdk-go-v2/service/ec2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func cloudHSMSignCSR(t *testing.T, csrPEM string) (string, string) {
	t.Helper()

	blk, _ := pem.Decode([]byte(csrPEM))
	require.NotNil(t, blk)

	csr, err := x509.ParseCertificateRequest(blk.Bytes)
	require.NoError(t, err)

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	caTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "it root"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	require.NoError(t, err)

	ca, err := x509.ParseCertificate(caDER)
	require.NoError(t, err)

	leafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "cluster"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(12 * time.Hour),
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, ca, csr.PublicKey, caKey)
	require.NoError(t, err)

	enc := func(der []byte) string {
		return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
	}

	return enc(leafDER), enc(caDER)
}

func TestIntegration_CloudHSMv2_ClusterLifecycle(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	ctx := t.Context()
	ec2 := createEC2Client(t)

	vpc, err := ec2.CreateVpc(ctx, &ec2sdk.CreateVpcInput{CidrBlock: aws.String("10.77.0.0/16")})
	require.NoError(t, err)

	subnet, err := ec2.CreateSubnet(ctx, &ec2sdk.CreateSubnetInput{
		VpcId: vpc.Vpc.VpcId, CidrBlock: aws.String("10.77.1.0/24"), AvailabilityZone: aws.String("us-east-1a"),
	})
	require.NoError(t, err)

	client := sdk.NewFromConfig(newSDKConfig(t), func(o *sdk.Options) { o.BaseEndpoint = aws.String(endpoint) })

	created, err := client.CreateCluster(ctx, &sdk.CreateClusterInput{
		HsmType:   aws.String("hsm1.medium"),
		SubnetIds: []string{aws.ToString(subnet.Subnet.SubnetId)},
		TagList:   []types.Tag{{Key: aws.String("env"), Value: aws.String("it")}},
	})
	require.NoError(t, err)

	id := created.Cluster.ClusterId

	_, err = client.CreateCluster(
		ctx,
		&sdk.CreateClusterInput{HsmType: aws.String("bogus"), SubnetIds: []string{"subnet-none"}},
	)
	assert.NotEmpty(t, awsErrorCode(err))

	describe := func() types.Cluster {
		out, descErr := client.DescribeClusters(ctx, &sdk.DescribeClustersInput{
			Filters: map[string][]string{"clusterIds": {aws.ToString(id)}},
		})
		require.NoError(t, descErr)
		require.Len(t, out.Clusters, 1)

		return out.Clusters[0]
	}

	waitState := func(want types.ClusterState) types.Cluster {
		var c types.Cluster

		require.Eventually(t, func() bool {
			c = describe()

			return c.State == want
		}, 30*time.Second, 250*time.Millisecond, "cluster state %s", want)

		return c
	}

	c := waitState(types.ClusterStateUninitialized)
	require.NotNil(t, c.Certificates)

	signed, root := cloudHSMSignCSR(t, aws.ToString(c.Certificates.ClusterCsr))
	_, err = client.InitializeCluster(ctx, &sdk.InitializeClusterInput{
		ClusterId: id, SignedCert: aws.String(signed), TrustAnchor: aws.String(root),
	})
	require.NoError(t, err)

	waitState(types.ClusterStateInitialized)

	hsmOut, err := client.CreateHsm(ctx, &sdk.CreateHsmInput{ClusterId: id, AvailabilityZone: aws.String("us-east-1a")})
	require.NoError(t, err)
	assert.Equal(t, types.HsmStateCreateInProgress, hsmOut.Hsm.State)

	c = waitState(types.ClusterStateActive)
	require.Len(t, c.Hsms, 1)

	_, err = client.DeleteCluster(ctx, &sdk.DeleteClusterInput{ClusterId: id})
	assert.Equal(t, "CloudHsmInvalidRequestException", awsErrorCode(err))

	tags, err := client.ListTags(ctx, &sdk.ListTagsInput{ResourceId: id})
	require.NoError(t, err)
	assert.Len(t, tags.TagList, 1)

	_, err = client.DeleteHsm(ctx, &sdk.DeleteHsmInput{ClusterId: id, HsmId: hsmOut.Hsm.HsmId})
	require.NoError(t, err)

	require.Eventually(t, func() bool { return len(describe().Hsms) == 0 }, 30*time.Second, 250*time.Millisecond)

	backups, err := client.DescribeBackups(ctx, &sdk.DescribeBackupsInput{
		Filters: map[string][]string{"clusterIds": {aws.ToString(id)}},
	})
	require.NoError(t, err)
	assert.NotEmpty(t, backups.Backups)

	_, err = client.DeleteCluster(ctx, &sdk.DeleteClusterInput{ClusterId: id})
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		out, descErr := client.DescribeClusters(ctx, &sdk.DescribeClustersInput{
			Filters: map[string][]string{"clusterIds": {aws.ToString(id)}},
		})

		return descErr == nil && (len(out.Clusters) == 0 || out.Clusters[0].State == types.ClusterStateDeleted)
	}, 30*time.Second, 250*time.Millisecond)
}
