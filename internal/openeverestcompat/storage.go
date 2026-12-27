// provider-sdk migrate wrote this file. It is yours now: change it, or
// replace its calls by the APIs it uses and delete it.

// Package openeverestcompat keeps the BackupStorage helpers provider-runtime
// had up to OpenEverest v2.0.0-alpha.2, on top of the APIs that replace them:
// Context.BackupStorageSettings, controller.ReadBackupStorage and
// controller.BackupStorageTLSConfig in provider-runtime, s3.DecodeStorage
// and the s3/client package in backupstorageclasses.
package openeverestcompat

import (
	"fmt"

	backupv1alpha1 "github.com/openeverest/openeverest/api/v2/backup/v1alpha1"
	s3class "github.com/openeverest/openeverest/backupstorageclasses/v2/s3"
	"github.com/openeverest/openeverest/provider-runtime/v2/controller"
)

// BackupStorageS3 decodes a BackupStorage of the s3 class: its connection
// parameters and the credentials of its authentication mode. It was
// (*controller.Context).BackupStorageS3.
func BackupStorageS3(c *controller.Context, bs *backupv1alpha1.BackupStorage) (s3class.Parameters, s3class.Credentials, error) {
	if err := checkS3Class(bs); err != nil {
		return s3class.Parameters{}, s3class.Credentials{}, err
	}
	settings, err := c.BackupStorageSettings(bs)
	if err != nil {
		return s3class.Parameters{}, s3class.Credentials{}, err
	}
	return decodeS3(settings)
}

// checkS3Class returns an error unless bs is of the s3 BackupStorageClass.
func checkS3Class(bs *backupv1alpha1.BackupStorage) error {
	if class := bs.Spec.BackupStorageClassRef.Name; class != s3class.ClassName {
		return fmt.Errorf("BackupStorage %q is of BackupStorageClass %q, not %q", bs.Name, class, s3class.ClassName)
	}
	return nil
}

// decodeS3 decodes the settings of an s3 storage.
func decodeS3(settings controller.StorageSettings) (s3class.Parameters, s3class.Credentials, error) {
	return s3class.DecodeStorage(
		s3class.Location{Bucket: settings.Bucket, Prefix: settings.Prefix},
		settings.Parameters, settings.AuthMode, settings.Credentials,
	)
}
