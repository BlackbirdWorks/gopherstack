package ec2_test

import (
	"strconv"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	ec2sdk "github.com/aws/aws-sdk-go-v2/service/ec2"
	"github.com/aws/aws-sdk-go-v2/service/ec2/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCreateTimeTagSpecification_Validation(t *testing.T) {
	t.Parallel()

	many := make([]types.Tag, 51)
	for i := range many {
		many[i] = types.Tag{Key: aws.String("k" + strconv.Itoa(i)), Value: aws.String("v")}
	}

	longKey := strings.Repeat("k", 129)
	longVal := strings.Repeat("v", 257)

	multiKey := strings.Repeat("é", 128)
	multiVal := strings.Repeat("é", 256)

	tests := []struct {
		name     string
		wantCode string
		tags     []types.Tag
	}{
		{"valid", "",
			[]types.Tag{{Key: aws.String("Name"), Value: aws.String("x")}}},
		{"aws prefix", "InvalidParameterValue",
			[]types.Tag{{Key: aws.String("aws:foo"), Value: aws.String("x")}}},
		{"aws prefix upper", "InvalidParameterValue",
			[]types.Tag{{Key: aws.String("AWS:foo"), Value: aws.String("x")}}},
		{"long key", "InvalidParameterValue",
			[]types.Tag{{Key: aws.String(longKey), Value: aws.String("x")}}},
		{"long value", "InvalidParameterValue",
			[]types.Tag{{Key: aws.String("k"), Value: aws.String(longVal)}}},
		{"too many", "TagLimitExceeded",
			many},
		{"multibyte key at char limit", "",
			[]types.Tag{{Key: aws.String(multiKey), Value: aws.String("x")}}},
		{"multibyte key over char limit", "InvalidParameterValue",
			[]types.Tag{{Key: aws.String(multiKey + "é"), Value: aws.String("x")}}},
		{"multibyte value at char limit", "",
			[]types.Tag{{Key: aws.String("k"), Value: aws.String(multiVal)}}},
		{"multibyte value over char limit", "InvalidParameterValue",
			[]types.Tag{{Key: aws.String("k"), Value: aws.String(multiVal + "é")}}},
	}

	creates := map[string]func(c *ec2sdk.Client, tags []types.Tag) error{
		"key pair": func(c *ec2sdk.Client, tags []types.Tag) error {
			_, err := c.CreateKeyPair(t.Context(), &ec2sdk.CreateKeyPairInput{
				KeyName:           aws.String("kp"),
				TagSpecifications: []types.TagSpecification{{ResourceType: types.ResourceTypeKeyPair, Tags: tags}},
			})

			return err
		},
		"security group": func(c *ec2sdk.Client, tags []types.Tag) error {
			_, err := c.CreateSecurityGroup(t.Context(), &ec2sdk.CreateSecurityGroupInput{
				GroupName: aws.String("sg"), Description: aws.String("d"),
				TagSpecifications: []types.TagSpecification{
					{ResourceType: types.ResourceTypeSecurityGroup, Tags: tags},
				},
			})

			return err
		},
		"vpc": func(c *ec2sdk.Client, tags []types.Tag) error {
			_, err := c.CreateVpc(t.Context(), &ec2sdk.CreateVpcInput{
				CidrBlock:         aws.String("10.9.0.0/16"),
				TagSpecifications: []types.TagSpecification{{ResourceType: types.ResourceTypeVpc, Tags: tags}},
			})

			return err
		},
	}

	for resName, create := range creates {
		for _, tt := range tests {
			t.Run(resName+" "+tt.name, func(t *testing.T) {
				t.Parallel()

				c := newTestEC2Client(t, newHandler())
				err := create(c, tt.tags)

				if tt.wantCode == "" {
					require.NoError(t, err)

					return
				}

				var apiErr smithy.APIError
				require.ErrorAs(t, err, &apiErr)
				assert.Equal(t, tt.wantCode, apiErr.ErrorCode())
			})
		}
	}
}

func TestCreateTimeTagSpecification_PinnedIDNotCounted(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		pinKey string
	}{
		{"gopherstack id", "gopherstack:id"},
		{"custom id", "_custom_id_"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tags := make([]types.Tag, 0, 51)
			for i := range 50 {
				tags = append(tags, types.Tag{Key: aws.String("k" + strconv.Itoa(i)), Value: aws.String("v")})
			}

			tags = append(tags, types.Tag{Key: aws.String(tt.pinKey), Value: aws.String("vpc-0123456789abcdef0")})

			c := newTestEC2Client(t, newHandler())
			out, err := c.CreateVpc(t.Context(), &ec2sdk.CreateVpcInput{
				CidrBlock:         aws.String("10.9.0.0/16"),
				TagSpecifications: []types.TagSpecification{{ResourceType: types.ResourceTypeVpc, Tags: tags}},
			})
			require.NoError(t, err)
			assert.Equal(t, "vpc-0123456789abcdef0", aws.ToString(out.Vpc.VpcId))
			assert.Len(t, out.Vpc.Tags, 50)
		})
	}
}
