package cloudformation_test

import (
	"bytes"
	"log/slog"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	cfnsdk "github.com/aws/aws-sdk-go-v2/service/cloudformation"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/pkgs/logger"
	"github.com/blackbirdworks/gopherstack/services/cloudformation"
)

func TestResourceTypeNames(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		typ     string
		wantErr string
	}{
		{name: "modelled", typ: "AWS::SQS::Queue"},
		{name: "real type of a known service", typ: "AWS::SQS::QueuePolicy"},
		{
			name: "unknown service", typ: "AWS::NoSuchService::Thing",
			wantErr: "Unrecognized resource types: [AWS::NoSuchService::Thing]",
		},
		{
			name: "unknown type of known service", typ: "AWS::SQS::NoSuchThing",
			wantErr: "Unrecognized resource types: [AWS::SQS::NoSuchThing]",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := newTestHandlerAndClient(t)

			_, err := client.CreateStack(t.Context(), &cfnsdk.CreateStackInput{
				StackName:    aws.String("types"),
				TemplateBody: aws.String(`{"Resources":{"R":{"Type":"` + tt.typ + `","Properties":{}}}}`),
			})

			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)

				return
			}

			require.NoError(t, err)
		})
	}
}

func TestUnprovisionedTypeIsLogged(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		typ        string
		wantLogged bool
	}{
		{name: "no provisioner", typ: "AWS::Bedrock::Guardrail", wantLogged: true},
		{name: "provisioned", typ: "AWS::SQS::Queue"},
		{name: "cloudformation family", typ: "AWS::CloudFormation::WaitConditionHandle"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var buf bytes.Buffer

			ctx := logger.Save(t.Context(), slog.New(slog.NewTextHandler(&buf, nil)))

			_, err := cloudformation.NewResourceCreator(nil).Create(ctx, "G", tt.typ, map[string]any{}, nil, nil)
			require.NoError(t, err)

			if tt.wantLogged {
				assert.Contains(t, buf.String(), "would create resource")
				assert.Contains(t, buf.String(), tt.typ)

				return
			}

			assert.NotContains(t, buf.String(), "would create resource")
		})
	}
}
