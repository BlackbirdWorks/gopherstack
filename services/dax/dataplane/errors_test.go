package dataplane_test

import (
	"bytes"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/gopherstack/services/dax/dataplane"
	ddb "github.com/blackbirdworks/gopherstack/services/dynamodb"
)

var errBoom = errors.New("boom")

// TestWriteBackendErrorCodeSequence pins the DAX error-code sequences that
// aws-dax-go's convertDaxError (client/error.go) maps to typed errors.
func TestWriteBackendErrorCodeSequence(t *testing.T) {
	t.Parallel()

	tests := []struct {
		err         error
		name        string
		wantName    string
		wantCodes   []int
		wantReasons []string
	}{
		{
			name: "conditional check", err: ddb.NewConditionalCheckFailedException("m"),
			wantCodes: []int{4, 37, 38, 39, 43}, wantName: "ConditionalCheckFailedException",
		},
		{
			name: "resource not found", err: ddb.NewResourceNotFoundException("m"),
			wantCodes: []int{4, 37, 38, 39, 41}, wantName: "ResourceNotFoundException",
		},
		{
			name: "throughput", err: ddb.NewProvisionedThroughputExceededException("m"),
			wantCodes: []int{4, 37, 38, 39, 40}, wantName: "ProvisionedThroughputExceededException",
		},
		{
			name: "item collection", err: ddb.NewItemCollectionSizeLimitExceededException("m"),
			wantCodes: []int{4, 37, 38, 39, 48}, wantName: "ItemCollectionSizeLimitExceededException",
		},
		{
			name: "txn conflict", err: ddb.NewTransactionConflictException("m"),
			wantCodes: []int{4, 37, 38, 39, 57}, wantName: "TransactionConflictException",
		},
		{
			name: "idempotent mismatch", err: ddb.NewIdempotentParameterMismatchException("m"),
			wantCodes: []int{4, 37, 38, 39, 60}, wantName: "IdempotentParameterMismatchException",
		},
		{
			name: "validation", err: ddb.NewValidationException("m"),
			wantCodes: []int{4, 37, 38, 39, 46}, wantName: "ValidationException",
		},
		{
			name: "unmapped is validation", err: errBoom,
			wantCodes: []int{4, 37, 38, 39, 46}, wantName: "ValidationException",
		},
		{
			name: "sdk conditional", err: &types.ConditionalCheckFailedException{},
			wantCodes: []int{4, 37, 38, 39, 43}, wantName: "ConditionalCheckFailedException",
		},
		{
			name: "txn canceled",
			err: ddb.NewTransactionCanceledException("m", []ddb.CancellationReason{
				{Code: "ConditionalCheckFailed", Message: "x"}, {Code: "None"},
			}),
			wantCodes: []int{4, 37, 38, 39, 58}, wantName: "TransactionCanceledException",
			wantReasons: []string{"ConditionalCheckFailed", "None"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var buf bytes.Buffer

			w := dataplane.NewTestWriter(&buf)
			require.NoError(t, dataplane.WriteBackendErrorForTest(w, tt.err))
			require.NoError(t, w.Flush())

			r := dataplane.NewTestReader(&buf)

			n, err := r.ReadArrayLength()
			require.NoError(t, err)

			codes := make([]int, n)
			for i := range codes {
				codes[i], err = r.ReadInt()
				require.NoError(t, err)
			}

			assert.Equal(t, tt.wantCodes, codes)

			_, err = r.ReadString()
			require.NoError(t, err)

			info, err := r.ReadArrayLength()
			require.NoError(t, err)

			wantInfo := 3
			if tt.wantReasons != nil {
				wantInfo = 4
			}

			require.Equal(t, wantInfo, info)
			isNil, err := r.ReadNull()
			require.NoError(t, err)
			require.True(t, isNil)

			name, err := r.ReadString()
			require.NoError(t, err)
			assert.Equal(t, tt.wantName, name)

			_, err = r.ReadInt()
			require.NoError(t, err)

			if tt.wantReasons == nil {
				return
			}

			flat, err := r.ReadArrayLength()
			require.NoError(t, err)
			require.Equal(t, 3*len(tt.wantReasons), flat)

			for _, want := range tt.wantReasons {
				got, rerr := r.ReadString()
				require.NoError(t, rerr)
				assert.Equal(t, want, got)

				if msgNil, nerr := r.ReadNull(); nerr != nil || !msgNil {
					_, serr := r.ReadString()
					require.NoError(t, serr)
				}

				itemNil, nerr := r.ReadNull()
				require.NoError(t, nerr)
				require.True(t, itemNil)
			}
		})
	}
}
