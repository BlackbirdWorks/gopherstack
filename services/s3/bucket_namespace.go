package s3

import (
	"context"
	"net/http"
	"strings"

	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/blackbirdworks/gopherstack/pkgs/awsmeta"
)

// maxBucketNameLen is the S3 general purpose bucket name length limit.
const maxBucketNameLen = 63

// validateBucketNamespace checks the x-amz-bucket-namespace header
// (s3@v1.118.1 serializers.go X-Amz-Bucket-Namespace, types.BucketNamespace).
// An account-regional bucket must be named <prefix>-<accountId>-<region>-an for the
// caller's account and the bucket's region (api_op_CreateBucket.go BucketNamespace).
func validateBucketNamespace(ctx context.Context, r *http.Request, bucketName, region string) error {
	ns := types.BucketNamespace(r.Header.Get("X-Amz-Bucket-Namespace"))

	switch ns {
	case "", types.BucketNamespaceGlobal:
		return nil
	case types.BucketNamespaceAccountRegional:
	default:
		return ErrInvalidArgument
	}

	suffix := "-" + awsmeta.Account(ctx) + "-" + region + "-an"
	if !strings.HasSuffix(bucketName, suffix) || len(bucketName) == len(suffix) || len(bucketName) > maxBucketNameLen {
		return ErrInvalidBucketName
	}

	return nil
}
