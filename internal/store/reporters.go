package store

import (
	"context"
	"fmt"
)

func (s *Store) UpdateReporterMetadataEncrypted(ctx context.Context, reporter string, encryptedMetadata []byte) error {
	query := `UPDATE reporters SET encrypted_metadata = $1 WHERE address = $2`
	_, err := s.pool.Exec(ctx, query, encryptedMetadata, reporter)
	if err != nil {
		return fmt.Errorf("update encrypted reporter metadata: %w", err)
	}
	return nil
}

func (s *Store) GetReporterEncryptedMetadata(ctx context.Context, reporter string) ([]byte, error) {
	query := `SELECT encrypted_metadata FROM reporters WHERE address = $1`
	var encrypted []byte
	err := s.pool.QueryRow(ctx, query, reporter).Scan(&encrypted)
	if err != nil {
		return nil, fmt.Errorf("get encrypted reporter metadata: %w", err)
	}
	return encrypted, nil
}
