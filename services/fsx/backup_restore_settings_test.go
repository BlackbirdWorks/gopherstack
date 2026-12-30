package fsx_test

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	fsxsdk "github.com/aws/aws-sdk-go-v2/service/fsx"
	"github.com/aws/aws-sdk-go-v2/service/fsx/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFileSystemRestoreSettings(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		kms        string
		subnets    []string
		groups     []string
		wantGroups []string
	}{
		{
			name: "groups and key", kms: "arn:aws:kms:us-east-1:000000000000:key/abc",
			subnets:    []string{"subnet-0123456789abcdef0"},
			groups:     []string{"sg-0123456789abcdef0", "sg-0fedcba9876543210"},
			wantGroups: []string{"sg-0123456789abcdef0", "sg-0fedcba9876543210"},
		},
		{name: "no groups", subnets: []string{"subnet-0123456789abcdef0"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			b, client := newRealismClient(t)

			out, err := client.CreateFileSystem(t.Context(), &fsxsdk.CreateFileSystemInput{
				FileSystemType:   types.FileSystemTypeLustre,
				StorageCapacity:  aws.Int32(1200),
				SubnetIds:        tt.subnets,
				SecurityGroupIds: tt.groups,
				KmsKeyId:         aws.String(tt.kms),
			})
			require.NoError(t, err)

			kms, subnets, groups, ok := b.FileSystemRestoreSettings(aws.ToString(out.FileSystem.FileSystemId))
			require.True(t, ok)
			assert.Equal(t, tt.subnets, subnets)
			assert.Equal(t, tt.wantGroups, groups)
			assert.Equal(t, aws.ToString(out.FileSystem.KmsKeyId), kms)

			_, _, _, ok = b.FileSystemRestoreSettings("fs-missing")
			assert.False(t, ok)
		})
	}
}
