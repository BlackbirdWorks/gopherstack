package integration_test

import (
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	acmsdk "github.com/aws/aws-sdk-go-v2/service/acm"
	acmtypes "github.com/aws/aws-sdk-go-v2/service/acm/types"
	"github.com/aws/aws-sdk-go-v2/service/kms"
	kmstypes "github.com/aws/aws-sdk-go-v2/service/kms/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	s3tablessdk "github.com/aws/aws-sdk-go-v2/service/s3tables"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIntegration_KMS_MLKEM512(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	client := createKMSClient(t)
	ctx := t.Context()

	created, err := client.CreateKey(ctx, &kms.CreateKeyInput{
		KeySpec:  kmstypes.KeySpecMlKem512,
		KeyUsage: kmstypes.KeyUsageType("ENCAPSULATE_DECAPSULATE"),
	})
	require.NoError(t, err)
	assert.Equal(t, kmstypes.KeySpecMlKem512, created.KeyMetadata.KeySpec)

	pub, err := client.GetPublicKey(ctx, &kms.GetPublicKeyInput{KeyId: created.KeyMetadata.KeyId})
	require.NoError(t, err)
	assert.NotEmpty(t, pub.PublicKey)

	sym, err := client.CreateKey(ctx, &kms.CreateKeyInput{})
	require.NoError(t, err)

	pair, err := client.GenerateDataKeyPair(ctx, &kms.GenerateDataKeyPairInput{
		KeyId: sym.KeyMetadata.KeyId, KeyPairSpec: kmstypes.DataKeyPairSpecMlKem512,
	})
	require.NoError(t, err)
	assert.Equal(t, kmstypes.DataKeyPairSpecMlKem512, pair.KeyPairSpec)
	assert.NotEmpty(t, pair.PublicKey)
	assert.NotEmpty(t, pair.PrivateKeyPlaintext)
	assert.NotEmpty(t, pair.PrivateKeyCiphertextBlob)
}

func TestIntegration_S3_MetadataConfigurationTables(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	s3c := createS3Client(t)
	tc := createS3TablesClient(t)
	ctx := t.Context()
	bucket := "integ-md-" + uuid.NewString()[:8]

	_, err := s3c.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)})
	require.NoError(t, err)

	_, err = s3c.CreateBucketMetadataConfiguration(ctx, &s3.CreateBucketMetadataConfigurationInput{
		Bucket: aws.String(bucket),
		MetadataConfiguration: &s3types.MetadataConfiguration{
			JournalTableConfiguration: &s3types.JournalTableConfiguration{
				RecordExpiration: &s3types.RecordExpiration{Expiration: s3types.ExpirationStateDisabled},
			},
			InventoryTableConfiguration: &s3types.InventoryTableConfiguration{
				ConfigurationState: s3types.InventoryConfigurationStateEnabled,
			},
		},
	})
	require.NoError(t, err)

	got, err := s3c.GetBucketMetadataConfiguration(ctx, &s3.GetBucketMetadataConfigurationInput{
		Bucket: aws.String(bucket),
	})
	require.NoError(t, err)

	res := got.GetBucketMetadataConfigurationResult.MetadataConfigurationResult
	require.NotNil(t, res)

	journalArn := aws.ToString(res.JournalTableConfigurationResult.TableArn)
	inventoryArn := aws.ToString(res.InventoryTableConfigurationResult.TableArn)
	assert.True(t, strings.HasPrefix(journalArn, "arn:aws:s3tables:"), journalArn)
	assert.True(t, strings.HasPrefix(inventoryArn, "arn:aws:s3tables:"), inventoryArn)

	ns := aws.ToString(res.DestinationResult.TableNamespace)
	listed, err := tc.ListTables(ctx, &s3tablessdk.ListTablesInput{
		TableBucketARN: res.DestinationResult.TableBucketArn, Namespace: aws.String(ns),
	})
	require.NoError(t, err)

	names := map[string]string{}
	for _, tbl := range listed.Tables {
		names[aws.ToString(tbl.Name)] = aws.ToString(tbl.TableARN)
	}

	assert.Equal(t, journalArn, names["journal"])
	assert.Equal(t, inventoryArn, names["inventory"])

	tbl, err := tc.GetTable(ctx, &s3tablessdk.GetTableInput{
		TableBucketARN: res.DestinationResult.TableBucketArn, Namespace: aws.String(ns), Name: aws.String("journal"),
	})
	require.NoError(t, err)
	assert.Equal(t, journalArn, aws.ToString(tbl.TableARN))

	_, err = s3c.DeleteBucketMetadataConfiguration(ctx, &s3.DeleteBucketMetadataConfigurationInput{
		Bucket: aws.String(bucket),
	})
	require.NoError(t, err)

	listed, err = tc.ListTables(ctx, &s3tablessdk.ListTablesInput{
		TableBucketARN: res.DestinationResult.TableBucketArn, Namespace: aws.String(ns),
	})
	require.NoError(t, err)
	assert.Empty(t, listed.Tables)
}

func TestIntegration_ACM_CrossAccountARN(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	owner := createACMClient(t)
	ctx := t.Context()

	cfg, err := config.LoadDefaultConfig(ctx,
		config.WithRegion("us-east-1"),
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("222222222222", "test", "")),
	)
	require.NoError(t, err)

	other := acmsdk.NewFromConfig(cfg, func(o *acmsdk.Options) { o.BaseEndpoint = aws.String(endpoint) })

	req, err := owner.RequestCertificate(ctx, &acmsdk.RequestCertificateInput{
		DomainName: aws.String("xacct-" + uuid.NewString()[:8] + ".example.com"),
	})
	require.NoError(t, err)

	_, err = owner.DescribeCertificate(ctx, &acmsdk.DescribeCertificateInput{CertificateArn: req.CertificateArn})
	require.NoError(t, err)

	_, err = other.DescribeCertificate(ctx, &acmsdk.DescribeCertificateInput{CertificateArn: req.CertificateArn})

	var nf *acmtypes.ResourceNotFoundException

	require.ErrorAs(t, err, &nf)
}
