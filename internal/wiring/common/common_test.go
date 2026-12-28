package common_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/gopherstack/internal/wiring/common"
)

func TestARNServiceIs(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		arn         string
		serviceName string
		want        bool
	}{
		{
			name:        "sqs_match",
			arn:         "arn:aws:sqs:us-east-1:123456789012:my-queue",
			serviceName: "sqs",
			want:        true,
		},
		{
			name:        "sqs_no_match_sns",
			arn:         "arn:aws:sqs:us-east-1:123456789012:my-queue",
			serviceName: "sns",
			want:        false,
		},
		{
			name:        "lambda_match",
			arn:         "arn:aws:lambda:us-east-1:123456789012:function:my-fn",
			serviceName: "lambda",
			want:        true,
		},
		{
			name:        "secretsmanager_match",
			arn:         "arn:aws:secretsmanager:us-east-1:123456789012:secret:my-secret-ABCDEF",
			serviceName: "secretsmanager",
			want:        true,
		},
		{
			name:        "secretsmanager_not_matched_by_sqs",
			arn:         "arn:aws:secretsmanager:us-east-1:123456789012:secret:my-sqs-secret-ABCDEF",
			serviceName: "sqs",
			want:        false,
		},
		{
			name:        "empty_arn",
			arn:         "",
			serviceName: "sqs",
			want:        false,
		},
		{
			name:        "invalid_arn",
			arn:         "not-an-arn",
			serviceName: "sqs",
			want:        false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, common.ARNServiceIs(tt.arn, tt.serviceName))
		})
	}
}

func TestResourceTypeFromARN(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		arn     string
		service string
		want    string
	}{
		{
			name:    "slash_separated_resource",
			arn:     "arn:aws:ecs:us-east-1:123456789012:cluster/my-cluster",
			service: "ecs",
			want:    "ecs:cluster",
		},
		{
			name:    "nested_slash_resource_takes_first_segment",
			arn:     "arn:aws:ecs:us-east-1:123456789012:service/my-cluster/my-service",
			service: "ecs",
			want:    "ecs:service",
		},
		{
			name:    "colon_separated_resource",
			arn:     "arn:aws:glue:us-east-1:123456789012:dataQualityRuleset/my-ruleset",
			service: "glue",
			want:    "glue:dataQualityRuleset",
		},
		{
			name:    "bare_resource_no_separator_falls_back_to_service",
			arn:     "arn:aws:sqs:us-east-1:123456789012:my-queue",
			service: "sqs",
			want:    "sqs",
		},
		{
			name:    "malformed_arn_falls_back_to_service",
			arn:     "not-an-arn",
			service: "ecs",
			want:    "ecs",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, common.ResourceTypeFromARN(tt.arn, tt.service))
		})
	}
}

func TestArnRegion(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		arn  string
		want string
	}{
		{name: "ecs-cluster", arn: "arn:aws:ecs:eu-west-1:000000000000:cluster/c", want: "eu-west-1"},
		{name: "global", arn: "arn:aws:iam::000000000000:role/r", want: ""},
		{name: "name", arn: "my-cluster", want: ""},
		{name: "empty", arn: "", want: ""},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tc.want, common.ARNRegion(tc.arn))
		})
	}
}
