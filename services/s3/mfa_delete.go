package s3

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// MFATokenValidator checks a one-time code against a virtual MFA device.
type MFATokenValidator interface {
	ValidateMFAToken(serialNumber, code string, at time.Time) error
}

// SetMFAValidator enables x-amz-mfa token validation against an MFA device store.
func (h *S3Handler) SetMFAValidator(v MFATokenValidator) { h.mfaValidator = v }

// SetClock overrides the time source used to validate MFA codes.
func (h *S3Handler) SetClock(now func() time.Time) { h.clock = now }

func (h *S3Handler) now() time.Time {
	if h.clock != nil {
		return h.clock()
	}

	return time.Now()
}

// requireMFA rejects a request lacking a valid x-amz-mfa when needed and the bucket has MFA Delete enabled
// (api_op_DeleteObject.go).
func (h *S3Handler) requireMFA(ctx context.Context, r *http.Request, bucketName string, needed bool) error {
	if !needed {
		return nil
	}

	out, err := h.Backend.GetBucketVersioning(ctx, &s3.GetBucketVersioningInput{Bucket: aws.String(bucketName)})
	if err == nil && out.MFADelete == types.MFADeleteStatusEnabled {
		return h.verifyMFAHeader(ctx, r, bucketName)
	}

	return nil
}

// verifyMFAHeader requires x-amz-mfa "<serial> <code>" naming an enabled virtual MFA device of the bucket
// owner's account and the device's current TOTP code.
func (h *S3Handler) verifyMFAHeader(ctx context.Context, r *http.Request, bucketName string) error {
	hdr := strings.TrimSpace(r.Header.Get("X-Amz-Mfa"))
	if hdr == "" {
		return ErrMFARequired
	}

	if h.mfaValidator == nil {
		return nil
	}

	serial, code, ok := strings.Cut(hdr, " ")
	if !ok || serial == "" || strings.TrimSpace(code) == "" {
		return ErrInvalidMFAToken
	}

	if owner := h.bucketOwnerAccount(ctx, bucketName); owner != "" && mfaSerialAccount(serial) != owner {
		return ErrInvalidMFAToken
	}

	if err := h.mfaValidator.ValidateMFAToken(serial, strings.TrimSpace(code), h.now()); err != nil {
		return ErrInvalidMFAToken
	}

	return nil
}

func (h *S3Handler) bucketOwnerAccount(ctx context.Context, bucketName string) string {
	o, ok := h.Backend.(interface {
		GetBucketOwnerAccount(ctx context.Context, bucketName string) (string, error)
	})
	if !ok {
		return ""
	}

	acct, err := o.GetBucketOwnerAccount(ctx, bucketName)
	if err != nil {
		return ""
	}

	return acct
}

// mfaSerialAccount returns the account id of a virtual MFA device ARN, or "" for any other serial.
func mfaSerialAccount(serial string) string {
	parts := strings.SplitN(serial, ":", arnPartCount)
	if len(parts) < arnPartCount || parts[0] != "arn" {
		return ""
	}

	return parts[4]
}

const arnPartCount = 6
