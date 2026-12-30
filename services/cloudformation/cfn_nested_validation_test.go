package cloudformation_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/cloudformation"
)

func TestNestedPropertyValidation(t *testing.T) {
	t.Parallel()

	encryption := func(byDefault string) string {
		return `{"Resources":{"B":{"Type":"AWS::S3::Bucket","Properties":{"BucketEncryption":` +
			`{"ServerSideEncryptionConfiguration":[{"ServerSideEncryptionByDefault":` + byDefault + `}]}}}}}`
	}

	tests := []struct {
		name    string
		tmpl    string
		wantErr string
	}{
		{name: "valid", tmpl: encryption(`{"SSEAlgorithm":"AES256"}`)},
		{
			name: "intrinsic object",
			tmpl: `{"Conditions":{"c":{"Fn::Equals":["a","a"]}},"Resources":{"B":{"Type":"AWS::S3::Bucket","Properties":` +
				`{"BucketEncryption":{"ServerSideEncryptionConfiguration":[{"ServerSideEncryptionByDefault":` +
				`{"Fn::If":["c",{"SSEAlgorithm":"AES256"},{"Ref":"AWS::NoValue"}]}}]}}}}}`,
		},
		{
			name: "extraneous nested key", tmpl: encryption(`{"SSEAlgorithm":"AES256","Bogus":"x"}`),
			wantErr: "#/BucketEncryption/ServerSideEncryptionConfiguration/0/ServerSideEncryptionByDefault: " +
				"extraneous key [Bogus] is not permitted",
		},
		{
			name: "missing required nested key", tmpl: encryption(`{"KMSMasterKeyID":"k"}`),
			wantErr: "ServerSideEncryptionByDefault: required key [SSEAlgorithm] not found",
		},
		{
			name: "nested wrong type", tmpl: encryption(`{"SSEAlgorithm":["AES256"]}`),
			wantErr: "ServerSideEncryptionByDefault/SSEAlgorithm: expected type: string, found: JSONArray",
		},
		{
			name:    "tag missing value",
			tmpl:    `{"Resources":{"B":{"Type":"AWS::S3::Bucket","Properties":{"Tags":[{"Key":"k"}]}}}}`,
			wantErr: "#/Tags/0: required key [Value] not found",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stack, err := newBackend().CreateStack(t.Context(), "s", tt.tmpl, nil, cloudformation.StackOptions{})
			if err != nil {
				require.NotEmpty(t, tt.wantErr)
				assert.Contains(t, err.Error(), tt.wantErr)

				return
			}

			if tt.wantErr == "" {
				assert.Equal(t, "CREATE_COMPLETE", stack.StackStatus)

				return
			}

			assert.Equal(t, "ROLLBACK_COMPLETE", stack.StackStatus)
			assert.Contains(t, stack.StackStatusReason, tt.wantErr)
		})
	}
}
