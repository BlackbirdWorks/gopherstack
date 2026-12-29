package cloudformation_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	cfnsdk "github.com/aws/aws-sdk-go-v2/service/cloudformation"
	"github.com/stretchr/testify/require"
)

const (
	policyAxesBase = `{"Resources":{
		"Bucket":{"Type":"AWS::S3::Bucket","Properties":{"BucketName":"orig"}},
		"Dep":{"Type":"AWS::SQS::Queue","Properties":{"QueueName":{"Fn::Join":["-",[{"Ref":"Bucket"},"q"]]}}},
		"Table":{"Type":"AWS::DynamoDB::Table","Properties":{"BillingMode":"PAY_PER_REQUEST",
			"KeySchema":[{"AttributeName":"id","KeyType":"HASH"}],
			"AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"}]}},
		"Queue":{"Type":"AWS::SQS::Queue","Properties":{"VisibilityTimeout":30}}
	}}`
	policyAxesReplaced = `{"Resources":{
		"Bucket":{"Type":"AWS::S3::Bucket","Properties":{"BucketName":"renamed"}},
		"Dep":{"Type":"AWS::SQS::Queue","Properties":{"QueueName":{"Fn::Join":["-",[{"Ref":"Bucket"},"q"]]}}},
		"Table":{"Type":"AWS::DynamoDB::Table","Properties":{"BillingMode":"PAY_PER_REQUEST",
			"KeySchema":[{"AttributeName":"id","KeyType":"HASH"}],
			"AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"}]}},
		"Queue":{"Type":"AWS::SQS::Queue","Properties":{"VisibilityTimeout":30}}
	}}`
	policyAxesTable = `{"Resources":{
		"Bucket":{"Type":"AWS::S3::Bucket","Properties":{"BucketName":"orig"}},
		"Dep":{"Type":"AWS::SQS::Queue","Properties":{"QueueName":{"Fn::Join":["-",[{"Ref":"Bucket"},"q"]]}}},
		"Table":{"Type":"AWS::DynamoDB::Table","Properties":{"BillingMode":"PAY_PER_REQUEST",
			"KeySchema":[{"AttributeName":"id","KeyType":"HASH"}],
			"AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"},
				{"AttributeName":"sk","AttributeType":"S"}]}},
		"Queue":{"Type":"AWS::SQS::Queue","Properties":{"VisibilityTimeout":30}}
	}}`
	policyAxesQueue = `{"Resources":{
		"Bucket":{"Type":"AWS::S3::Bucket","Properties":{"BucketName":"orig"}},
		"Dep":{"Type":"AWS::SQS::Queue","Properties":{"QueueName":{"Fn::Join":["-",[{"Ref":"Bucket"},"q"]]}}},
		"Table":{"Type":"AWS::DynamoDB::Table","Properties":{"BillingMode":"PAY_PER_REQUEST",
			"KeySchema":[{"AttributeName":"id","KeyType":"HASH"}],
			"AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"}]}},
		"Queue":{"Type":"AWS::SQS::Queue","Properties":{"VisibilityTimeout":99}}
	}}`
)

func TestStackPolicyAxes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		policy   string
		update   string
		wantDeny string
	}{
		{
			name: "allow notresource does not protect the excluded resource",
			policy: `{"Statement":[{"Effect":"Allow","Action":"Update:*","Principal":"*",
				"NotResource":"LogicalResourceId/Queue"}]}`,
			update: policyAxesQueue,
		},
		{
			name: "deny notresource still inverts",
			policy: `{"Statement":[{"Effect":"Allow","Action":"Update:*","Principal":"*","Resource":"*"},
				{"Effect":"Deny","Action":"Update:*","Principal":"*","NotResource":"LogicalResourceId/Bucket"}]}`,
			update:   policyAxesQueue,
			wantDeny: "Update:Modify on resource Queue",
		},
		{
			name: "conditional replacement is an in place modify",
			policy: `{"Statement":[{"Effect":"Allow","Action":"Update:*","Principal":"*","Resource":"*"},
				{"Effect":"Deny","Action":"Update:Replace","Principal":"*","Resource":"LogicalResourceId/Table"}]}`,
			update: policyAxesTable,
		},
		{
			name: "dependent of a replaced resource is gated as modify",
			policy: `{"Statement":[{"Effect":"Allow","Action":"Update:*","Principal":"*","Resource":"*"},
				{"Effect":"Deny","Action":"Update:Modify","Principal":"*","Resource":"LogicalResourceId/Dep"}]}`,
			update:   policyAxesReplaced,
			wantDeny: "Update:Modify on resource Dep",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, client := newTestHandlerAndClientWithBackend(t)

			_, err := client.CreateStack(t.Context(), &cfnsdk.CreateStackInput{
				StackName: aws.String("axes"), TemplateBody: aws.String(policyAxesBase),
			})
			require.NoError(t, err)

			_, err = client.SetStackPolicy(t.Context(), &cfnsdk.SetStackPolicyInput{
				StackName: aws.String("axes"), StackPolicyBody: aws.String(tt.policy),
			})
			require.NoError(t, err)

			_, err = client.UpdateStack(t.Context(), &cfnsdk.UpdateStackInput{
				StackName: aws.String("axes"), TemplateBody: aws.String(tt.update),
			})

			if tt.wantDeny == "" {
				require.NoError(t, err)

				return
			}

			require.ErrorContains(t, err, tt.wantDeny)
		})
	}
}

func conditionalDependentTemplate(bucketName, depCondition, depName string) string {
	return `{"Conditions":{"Never":{"Fn::Equals":["a","b"]},"Always":{"Fn::Equals":["a","a"]}},"Resources":{
		"Bucket":{"Type":"AWS::S3::Bucket","Properties":{"BucketName":"` + bucketName + `"}},
		"Dep":{` + depCondition + `"Type":"AWS::SQS::Queue","Properties":{"QueueName":` + depName + `}}
	}}`
}

func TestStackPolicyDependentConditions(t *testing.T) {
	t.Parallel()

	denyDep := `{"Statement":[{"Effect":"Allow","Action":"Update:*","Principal":"*","Resource":"*"},
		{"Effect":"Deny","Action":"Update:Modify","Principal":"*","Resource":"LogicalResourceId/Dep"}]}`

	tests := []struct {
		name      string
		condition string
		queueName string
		wantDeny  bool
	}{
		{name: "false resource condition", condition: `"Condition":"Never",`, queueName: `{"Ref":"Bucket"}`},
		{
			name: "true resource condition", condition: `"Condition":"Always",`,
			queueName: `{"Ref":"Bucket"}`, wantDeny: true,
		},
		{name: "inactive if branch", queueName: `{"Fn::If":["Never",{"Ref":"Bucket"},"fixed"]}`},
		{name: "selected if branch", queueName: `{"Fn::If":["Always",{"Ref":"Bucket"},"fixed"]}`, wantDeny: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, client := newTestHandlerAndClientWithBackend(t)

			_, err := client.CreateStack(t.Context(), &cfnsdk.CreateStackInput{
				StackName:    aws.String("deps"),
				TemplateBody: aws.String(conditionalDependentTemplate("orig", tt.condition, tt.queueName)),
			})
			require.NoError(t, err)

			_, err = client.SetStackPolicy(t.Context(), &cfnsdk.SetStackPolicyInput{
				StackName: aws.String("deps"), StackPolicyBody: aws.String(denyDep),
			})
			require.NoError(t, err)

			_, err = client.UpdateStack(t.Context(), &cfnsdk.UpdateStackInput{
				StackName:    aws.String("deps"),
				TemplateBody: aws.String(conditionalDependentTemplate("renamed", tt.condition, tt.queueName)),
			})

			if tt.wantDeny {
				require.ErrorContains(t, err, "Update:Modify on resource Dep")

				return
			}

			require.NoError(t, err)
		})
	}
}
