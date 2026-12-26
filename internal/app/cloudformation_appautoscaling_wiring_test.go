package app

import (
	"encoding/json/v2"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/applicationautoscaling"
	aastypes "github.com/aws/aws-sdk-go-v2/service/applicationautoscaling/types"
	"github.com/aws/aws-sdk-go-v2/service/cloudformation"
	cfntypes "github.com/aws/aws-sdk-go-v2/service/cloudformation/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/jsonx"
)

func TestCloudFormationProvisionsApplicationAutoScaling(t *testing.T) {
	t.Parallel()

	const (
		resourceID = "table/cfn-aas-table"
		dimension  = "dynamodb:table:WriteCapacityUnits"
		namespace  = "dynamodb"
		policyName = "cfn-aas-policy"
	)

	tests := []struct {
		name      string
		policyRef bool
	}{
		{name: "target and policy"},
		{name: "policy by target ref", policyRef: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			policyProps := map[string]any{
				"PolicyName": policyName,
				"PolicyType": "TargetTrackingScaling",
			}
			if tt.policyRef {
				policyProps["ScalingTargetId"] = map[string]any{"Ref": "Target"}
			} else {
				policyProps["ServiceNamespace"] = namespace
				policyProps["ResourceId"] = resourceID
				policyProps["ScalableDimension"] = dimension
			}

			template, err := json.Marshal(map[string]any{
				"Resources": map[string]any{
					"Table": map[string]any{
						"Type": "AWS::DynamoDB::Table",
						"Properties": map[string]any{
							"TableName": "cfn-aas-table",
							"AttributeDefinitions": []any{
								map[string]any{"AttributeName": "pk", "AttributeType": "S"},
							},
							"KeySchema": []any{
								map[string]any{"AttributeName": "pk", "KeyType": "HASH"},
							},
							"BillingMode": "PROVISIONED",
							"ProvisionedThroughput": map[string]any{
								"ReadCapacityUnits": 5, "WriteCapacityUnits": 5,
							},
						},
					},
					"Target": map[string]any{
						"Type":      "AWS::ApplicationAutoScaling::ScalableTarget",
						"DependsOn": "Table",
						"Properties": map[string]any{
							"ServiceNamespace":  namespace,
							"ResourceId":        resourceID,
							"ScalableDimension": dimension,
							"MinCapacity":       5,
							"MaxCapacity":       50,
						},
					},
					"Policy": map[string]any{
						"Type":       "AWS::ApplicationAutoScaling::ScalingPolicy",
						"DependsOn":  "Target",
						"Properties": policyProps,
					},
				},
			}, jsonx.V1())
			require.NoError(t, err)

			fx := newSFNFixture(t)
			cfn := cloudformation.NewFromConfig(fx.cfg)
			aas := applicationautoscaling.NewFromConfig(fx.cfg)

			_, err = cfn.CreateStack(t.Context(), &cloudformation.CreateStackInput{
				StackName: aws.String("aas-stack"), TemplateBody: aws.String(string(template)),
			})
			require.NoError(t, err)

			stack := waitStack(t, cfn, "aas-stack")
			require.Equal(
				t, cfntypes.StackStatusCreateComplete, stack.StackStatus, aws.ToString(stack.StackStatusReason),
			)

			res, err := cfn.DescribeStackResources(t.Context(), &cloudformation.DescribeStackResourcesInput{
				StackName: aws.String("aas-stack"),
			})
			require.NoError(t, err)
			require.Len(t, res.StackResources, 3)

			for _, r := range res.StackResources {
				if aws.ToString(r.LogicalResourceId) == "Table" {
					continue
				}

				id, logical := aws.ToString(r.PhysicalResourceId), aws.ToString(r.LogicalResourceId)
				assert.NotEmpty(t, id, logical)
				assert.False(t, strings.HasSuffix(id, "-stub"), logical)

				if logical == "Target" {
					assert.Equal(t, resourceID+"|"+dimension+"|"+namespace, id)
				}
			}

			ns := aastypes.ServiceNamespaceDynamodb
			targetsIn := &applicationautoscaling.DescribeScalableTargetsInput{
				ServiceNamespace: ns, ResourceIds: []string{resourceID},
			}
			targets, err := aas.DescribeScalableTargets(t.Context(), targetsIn)
			require.NoError(t, err)
			require.Len(t, targets.ScalableTargets, 1)
			assert.Equal(t, int32(5), aws.ToInt32(targets.ScalableTargets[0].MinCapacity))
			assert.Equal(t, int32(50), aws.ToInt32(targets.ScalableTargets[0].MaxCapacity))

			policiesIn := &applicationautoscaling.DescribeScalingPoliciesInput{
				ServiceNamespace: ns, ResourceId: aws.String(resourceID),
			}
			policies, err := aas.DescribeScalingPolicies(t.Context(), policiesIn)
			require.NoError(t, err)
			require.Len(t, policies.ScalingPolicies, 1)
			assert.Equal(t, policyName, aws.ToString(policies.ScalingPolicies[0].PolicyName))

			delIn := &cloudformation.DeleteStackInput{StackName: aws.String("aas-stack")}
			_, err = cfn.DeleteStack(t.Context(), delIn)
			require.NoError(t, err)

			require.Eventually(t, func() bool {
				ts, terr := aas.DescribeScalableTargets(
					t.Context(), &applicationautoscaling.DescribeScalableTargetsInput{ServiceNamespace: ns},
				)
				ps, perr := aas.DescribeScalingPolicies(
					t.Context(), &applicationautoscaling.DescribeScalingPoliciesInput{ServiceNamespace: ns},
				)

				return terr == nil && perr == nil && len(ts.ScalableTargets) == 0 && len(ps.ScalingPolicies) == 0
			}, 30*time.Second, 50*time.Millisecond)
		})
	}
}
