package app

import (
	"context"
	"fmt"
	"strings"

	"github.com/blackbirdworks/gopherstack/pkgs/service"
	s3backend "github.com/blackbirdworks/gopherstack/services/s3"
	s3vectorsbackend "github.com/blackbirdworks/gopherstack/services/s3vectors"
)

type s3VectorsLogTargets struct{ s3 *s3backend.InMemoryBackend }

func (l s3VectorsLogTargets) CheckLogTarget(bucket, region string) error {
	got := l.s3.BucketRegion(bucket)
	if got == "" {
		return fmt.Errorf("%w: target bucket %q does not exist", s3vectorsbackend.ErrLogTargetInvalid, bucket)
	}

	if got != region {
		return fmt.Errorf(
			"%w: target bucket %q is not in Region %s",
			s3vectorsbackend.ErrLogTargetInvalid,
			bucket,
			region,
		)
	}

	ctx := context.Background()

	if enc, err := l.s3.GetBucketEncryption(ctx, bucket); err == nil && strings.Contains(enc, "aws:kms") {
		return fmt.Errorf(
			"%w: target bucket %q uses KMS default encryption",
			s3vectorsbackend.ErrLogTargetInvalid,
			bucket,
		)
	}

	if lock, err := l.s3.GetObjectLockConfiguration(ctx, bucket); err == nil && strings.Contains(lock, ">Enabled<") {
		return fmt.Errorf("%w: target bucket %q has Object Lock enabled", s3vectorsbackend.ErrLogTargetInvalid, bucket)
	}

	return nil
}

func wireS3VectorsLogTargets(vecReg, s3Reg service.Registerable) {
	vecH, ok := vecReg.(*s3vectorsbackend.Handler)
	if !ok {
		return
	}

	s3H, ok := s3Reg.(*s3backend.S3Handler)
	if !ok {
		return
	}

	if s3Bk, bkOk := s3H.Backend.(*s3backend.InMemoryBackend); bkOk {
		vecH.Backend.SetLogTargetChecker(s3VectorsLogTargets{s3: s3Bk})
	}
}
