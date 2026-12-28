package integration_test

import (
	"archive/zip"
	"bytes"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	lambdaclientsdk "github.com/aws/aws-sdk-go-v2/service/lambda"
	lambdatypes "github.com/aws/aws-sdk-go-v2/service/lambda/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func storedZip(t *testing.T, size int) []byte {
	t.Helper()

	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)

	w, err := zw.CreateHeader(&zip.FileHeader{Name: "bootstrap", Method: zip.Store})
	require.NoError(t, err)

	_, err = w.Write(make([]byte, size))
	require.NoError(t, err)
	require.NoError(t, zw.Close())

	return buf.Bytes()
}

func TestLambdaCreateFunction_LargeDirectZip(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		size int
	}{
		{name: "12mib", size: 12 << 20},
		{name: "30mib", size: 30 << 20},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := createLambdaClient(t)
			ctx := t.Context()
			fnName := "large-zip-" + tt.name

			out, err := client.CreateFunction(ctx, &lambdaclientsdk.CreateFunctionInput{
				FunctionName: aws.String(fnName),
				Runtime:      lambdatypes.RuntimeProvidedal2023,
				Handler:      aws.String("bootstrap"),
				Role:         aws.String("arn:aws:iam::000000000000:role/r"),
				Code:         &lambdatypes.FunctionCode{ZipFile: storedZip(t, tt.size)},
			})
			require.NoError(t, err)
			t.Cleanup(func() {
				cctx, cancel := cleanupContext(t)
				defer cancel()

				_, _ = client.DeleteFunction(cctx, &lambdaclientsdk.DeleteFunctionInput{
					FunctionName: aws.String(fnName),
				})
			})
			assert.Greater(t, out.CodeSize, int64(tt.size))
		})
	}
}
