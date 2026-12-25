package integration_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ec2sdk "github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestIntegration_EC2_KeyPair_Tags covers the terraform default_tags flow on aws_key_pair:
// tags given at create are described back, CreateTags and DeleteTags take the key- id, and
// deleting the key pair leaves no tag entries behind.
func TestIntegration_EC2_KeyPair_Tags(t *testing.T) {
	t.Parallel()
	dumpContainerLogsOnFailure(t)

	client := createEC2Client(t)
	ctx := t.Context()

	name := "kp-tags-" + uuid.NewString()[:8]

	imp, err := client.ImportKeyPair(ctx, &ec2sdk.ImportKeyPairInput{
		KeyName:           aws.String(name),
		PublicKeyMaterial: []byte("ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOMqqnkVzrm0SdG6UOoqKLsabgH5C9okWi0dh2l9GKJl t"),
		TagSpecifications: []ec2types.TagSpecification{{
			ResourceType: ec2types.ResourceTypeKeyPair,
			Tags:         []ec2types.Tag{{Key: aws.String("Environment"), Value: aws.String("production")}},
		}},
	})
	require.NoError(t, err)

	id := aws.ToString(imp.KeyPairId)
	require.NotEmpty(t, id)

	t.Cleanup(func() {
		cleanupCtx, cancel := cleanupContext(t)
		defer cancel()

		_, _ = client.DeleteKeyPair(cleanupCtx, &ec2sdk.DeleteKeyPairInput{KeyName: aws.String(name)})
	})

	describe := func() map[string]string {
		out, descErr := client.DescribeKeyPairs(ctx, &ec2sdk.DescribeKeyPairsInput{KeyPairIds: []string{id}})
		require.NoError(t, descErr)
		require.Len(t, out.KeyPairs, 1)

		return sgRuleTagMap(out.KeyPairs[0].Tags)
	}

	assert.Equal(t, map[string]string{"Environment": "production"}, describe())

	_, err = client.CreateTags(ctx, &ec2sdk.CreateTagsInput{
		Resources: []string{id},
		Tags:      []ec2types.Tag{{Key: aws.String("Environment"), Value: aws.String("staging")}},
	})
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"Environment": "staging"}, describe())

	tags, err := client.DescribeTags(ctx, &ec2sdk.DescribeTagsInput{
		Filters: []ec2types.Filter{{Name: aws.String("resource-id"), Values: []string{id}}},
	})
	require.NoError(t, err)
	require.Len(t, tags.Tags, 1)
	assert.Equal(t, ec2types.ResourceTypeKeyPair, tags.Tags[0].ResourceType)

	_, err = client.DeleteTags(ctx, &ec2sdk.DeleteTagsInput{
		Resources: []string{id}, Tags: []ec2types.Tag{{Key: aws.String("Environment")}},
	})
	require.NoError(t, err)
	assert.Empty(t, describe())

	_, err = client.CreateTags(ctx, &ec2sdk.CreateTagsInput{
		Resources: []string{id},
		Tags:      []ec2types.Tag{{Key: aws.String("k"), Value: aws.String("v")}},
	})
	require.NoError(t, err)

	_, err = client.DeleteKeyPair(ctx, &ec2sdk.DeleteKeyPairInput{KeyPairId: aws.String(id)})
	require.NoError(t, err)

	left, err := client.DescribeTags(ctx, &ec2sdk.DescribeTagsInput{
		Filters: []ec2types.Filter{{Name: aws.String("resource-id"), Values: []string{id}}},
	})
	require.NoError(t, err)
	assert.Empty(t, left.Tags)
}
