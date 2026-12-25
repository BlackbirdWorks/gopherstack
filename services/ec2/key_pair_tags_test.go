package ec2_test

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ec2sdk "github.com/aws/aws-sdk-go-v2/service/ec2"
	"github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
	"github.com/blackbirdworks/gopherstack/services/ec2"
)

func newKeyPairEnv(t *testing.T) (*ec2sdk.Client, *ec2.InMemoryBackend) {
	t.Helper()

	b := ec2.NewInMemoryBackend("000000000000", "us-east-1")
	h := ec2.NewHandler(b)
	h.AccountID = "000000000000"
	h.Region = "us-east-1"

	return newTestEC2Client(t, h), b
}

func keyPairTagSpec(k, v string) []types.TagSpecification {
	return []types.TagSpecification{{
		ResourceType: types.ResourceTypeKeyPair,
		Tags:         []types.Tag{{Key: aws.String(k), Value: aws.String(v)}},
	}}
}

func createKeyPairVia(t *testing.T, c *ec2sdk.Client, how, name string) string {
	t.Helper()

	const pub = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOMqqnkVzrm0SdG6UOoqKLsabgH5C9okWi0dh2l9GKJl t"

	if how == "import" {
		out, err := c.ImportKeyPair(t.Context(), &ec2sdk.ImportKeyPairInput{
			KeyName:           aws.String(name),
			PublicKeyMaterial: []byte(pub),
			TagSpecifications: keyPairTagSpec("Environment", "production"),
		})
		require.NoError(t, err)
		assert.Equal(t, map[string]string{"Environment": "production"}, tagsToMap(out.Tags))

		return aws.ToString(out.KeyPairId)
	}

	out, err := c.CreateKeyPair(t.Context(), &ec2sdk.CreateKeyPairInput{
		KeyName:           aws.String(name),
		TagSpecifications: keyPairTagSpec("Environment", "production"),
	})
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"Environment": "production"}, tagsToMap(out.Tags))

	return aws.ToString(out.KeyPairId)
}

func describeKeyPairTags(t *testing.T, c *ec2sdk.Client, id string) map[string]string {
	t.Helper()

	out, err := c.DescribeKeyPairs(t.Context(), &ec2sdk.DescribeKeyPairsInput{KeyPairIds: []string{id}})
	require.NoError(t, err)
	require.Len(t, out.KeyPairs, 1)

	return tagsToMap(out.KeyPairs[0].Tags)
}

func TestKeyPairTags_Lifecycle(t *testing.T) {
	t.Parallel()

	for _, how := range []string{"create", "import"} {
		t.Run(how, func(t *testing.T) {
			t.Parallel()

			c, _ := newKeyPairEnv(t)
			id := createKeyPairVia(t, c, how, "tagged-"+how)
			assert.Equal(t, map[string]string{"Environment": "production"}, describeKeyPairTags(t, c, id))

			_, err := c.CreateTags(t.Context(), &ec2sdk.CreateTagsInput{
				Resources: []string{id},
				Tags: []types.Tag{
					{Key: aws.String("Environment"), Value: aws.String("staging")},
					{Key: aws.String("Name"), Value: aws.String("k")},
				},
			})
			require.NoError(t, err)
			assert.Equal(t, map[string]string{"Environment": "staging", "Name": "k"}, describeKeyPairTags(t, c, id))

			dt, err := c.DescribeTags(t.Context(), &ec2sdk.DescribeTagsInput{
				Filters: []types.Filter{{Name: aws.String("resource-id"), Values: []string{id}}},
			})
			require.NoError(t, err)
			require.Len(t, dt.Tags, 2)

			for _, tg := range dt.Tags {
				assert.Equal(t, types.ResourceTypeKeyPair, tg.ResourceType)
			}

			_, err = c.DeleteTags(t.Context(), &ec2sdk.DeleteTagsInput{
				Resources: []string{id}, Tags: []types.Tag{{Key: aws.String("Name")}},
			})
			require.NoError(t, err)
			assert.Equal(t, map[string]string{"Environment": "staging"}, describeKeyPairTags(t, c, id))
		})
	}
}

func TestKeyPairTags_Filters(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		filter types.Filter
		want   int
	}{
		{"tag key", types.Filter{Name: aws.String("tag-key"), Values: []string{"Environment"}}, 1},
		{"tag value", types.Filter{Name: aws.String("tag:Environment"), Values: []string{"production"}}, 1},
		{"tag miss", types.Filter{Name: aws.String("tag:Environment"), Values: []string{"dev"}}, 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			c, _ := newKeyPairEnv(t)
			createKeyPairVia(t, c, "create", "filtered")
			_, err := c.CreateKeyPair(t.Context(), &ec2sdk.CreateKeyPairInput{KeyName: aws.String("plain")})
			require.NoError(t, err)

			out, err := c.DescribeKeyPairs(t.Context(), &ec2sdk.DescribeKeyPairsInput{
				Filters: []types.Filter{tt.filter},
			})
			require.NoError(t, err)
			assert.Len(t, out.KeyPairs, tt.want)
		})
	}
}

func TestKeyPairTags_UnknownAndName(t *testing.T) {
	t.Parallel()

	tests := []struct {
		id   func(id string) string
		name string
	}{
		{func(string) string { return "named" }, "key name"},
		{func(string) string { return "key-0123456789abcdef0" }, "unknown id"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			c, _ := newKeyPairEnv(t)
			id := createKeyPairVia(t, c, "create", "named")

			_, err := c.CreateTags(t.Context(), &ec2sdk.CreateTagsInput{
				Resources: []string{tt.id(id)},
				Tags:      []types.Tag{{Key: aws.String("k"), Value: aws.String("v")}},
			})
			require.Error(t, err)
			assert.Contains(t, err.Error(), "InvalidParameterValue")
		})
	}
}

func TestKeyPairTags_DescribeAndDeleteByID(t *testing.T) {
	t.Parallel()

	c, b := newKeyPairEnv(t)
	id := createKeyPairVia(t, c, "create", "by-id")

	_, err := c.DescribeKeyPairs(t.Context(), &ec2sdk.DescribeKeyPairsInput{
		KeyPairIds: []string{"key-0123456789abcdef0"},
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "InvalidKeyPair.NotFound")

	_, err = c.DeleteKeyPair(t.Context(), &ec2sdk.DeleteKeyPairInput{KeyPairId: aws.String("key-0123456789abcdef0")})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "InvalidKeyPair.NotFound")

	out, err := c.DeleteKeyPair(t.Context(), &ec2sdk.DeleteKeyPairInput{KeyPairId: aws.String(id)})
	require.NoError(t, err)
	assert.Equal(t, id, aws.ToString(out.KeyPairId))
	assert.Empty(t, b.DescribeKeyPairs(nil))
	assert.Empty(t, b.TagsForResource(id))

	dt, err := c.DescribeTags(t.Context(), &ec2sdk.DescribeTagsInput{})
	require.NoError(t, err)
	assert.Empty(t, dt.Tags)
}

func TestKeyPairTags_DeleteByNameDropsTags(t *testing.T) {
	t.Parallel()

	c, b := newKeyPairEnv(t)
	id := createKeyPairVia(t, c, "create", "by-name")

	_, err := c.DeleteKeyPair(t.Context(), &ec2sdk.DeleteKeyPairInput{KeyName: aws.String("by-name")})
	require.NoError(t, err)
	assert.Empty(t, b.TagsForResource(id))
}

func TestKeyPairTags_RestoreMigratesNameKeyedTags(t *testing.T) {
	t.Parallel()

	src := ec2.NewInMemoryBackend("000000000000", "us-east-1")
	kp, err := src.CreateKeyPair("legacy", map[string]string{"Environment": "production"})
	require.NoError(t, err)

	var snap map[string]jsontext.Value
	require.NoError(t, json.Unmarshal(src.Snapshot(t.Context()), &snap, jsonx.V1()))

	var tags map[string]map[string]string
	require.NoError(t, json.Unmarshal(snap["tags"], &tags, jsonx.V1()))
	require.Contains(t, tags, kp.KeyPairID)

	tags["legacy"] = tags[kp.KeyPairID]
	delete(tags, kp.KeyPairID)

	var err2 error
	snap["tags"], err2 = json.Marshal(tags, jsonx.V1())
	require.NoError(t, err2)

	data, err := json.Marshal(snap, jsonx.V1())
	require.NoError(t, err)

	dst := ec2.NewInMemoryBackend("000000000000", "us-east-1")
	require.NoError(t, dst.Restore(t.Context(), data))

	assert.Equal(t, map[string]string{"Environment": "production"}, dst.TagsForResource(kp.KeyPairID))
	assert.Empty(t, dst.TagsForResource("legacy"))
	require.NoError(t, dst.CreateTags([]string{kp.KeyPairID}, map[string]string{"k": "v"}))
}
