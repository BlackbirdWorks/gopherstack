package storage

import (
	"github.com/blackbirdworks/gopherstack/pkgs/service"
	backupbackend "github.com/blackbirdworks/gopherstack/services/backup"
	s3backend "github.com/blackbirdworks/gopherstack/services/s3"
)

// wireBackupS3 connects the Backup backend to S3 so StartBackupJob validates
// an S3-typed ResourceArn names a bucket that actually exists, instead of
// accepting any non-empty ResourceArn regardless of whether it resolves to a
// real resource (gopherstack-0o0q). s3.InMemoryBackend already satisfies
// backup.S3Backend directly, so no adapter is needed.
func wireBackupS3(backupReg, s3Reg service.Registerable) {
	backupH, ok := backupReg.(*backupbackend.Handler)
	if !ok {
		return
	}

	s3H, s3Ok := s3Reg.(*s3backend.S3Handler)
	if !s3Ok {
		return
	}

	s3Bk, s3BkOk := s3H.Backend.(*s3backend.InMemoryBackend)
	if !s3BkOk {
		return
	}

	backupH.Backend.SetObjectStore(s3Bk)
}
