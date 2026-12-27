package datastore

import (
	"context"

	"github.com/file-uploaderr/processor/internal/database/fileblob"
	"github.com/jackc/pgx/v5/pgxpool"
)

type VerificationResult struct {
	*fileblob.VerifyMultipartFileUploadRow
	IsVerified bool
}

type DBStore struct {
	connection *pgxpool.Pool
}

func (db *DBStore) MarkAsVerified(ctx context.Context, blobID int64) (fileblob.VerifyMultipartFileUploadRow, error) {
	file, err := fileblob.New(db.connection).VerifyMultipartFileUpload(ctx, blobID)
	if err != nil {
		return fileblob.VerifyMultipartFileUploadRow{}, err
	}
	return file, nil
}

func New(dbConnPool *pgxpool.Pool) DBStore {
	return DBStore{
		connection: dbConnPool,
	}
}
