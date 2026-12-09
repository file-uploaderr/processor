package datastore

import (
	"context"
	"encoding/json"
	"net/url"
	"os"
	"time"

	"github.com/aws/aws-secretsmanager-caching-go/v2/secretcache"
	"github.com/file-uploaderr/processor/internal/database/fileblob"
	"github.com/jackc/pgx/v5"
)

type VerificationResult struct {
	*fileblob.VerifyMultipartFileUploadRow
	IsVerified bool
}

type storedSecret struct {
	Username string
	Password string
}

type DBStore struct {
	connection *pgx.Conn
}

func (db *DBStore) MarkAsVerified(ctx context.Context, blobID int64) (fileblob.VerifyMultipartFileUploadRow, error) {
	file, err := fileblob.New(db.connection).VerifyMultipartFileUpload(ctx, blobID)
	if err != nil {
		return fileblob.VerifyMultipartFileUploadRow{}, err
	}
	return file, nil
}

func New(dbCredentialsCache *secretcache.Cache) (DBStore, error) {
	conn, err := createDBConnection(dbCredentialsCache)
	if err != nil {
		return DBStore{}, err
	}
	return DBStore{
		connection: conn,
	}, nil
}

func createDBConnection(dbCredentialsCache *secretcache.Cache) (*pgx.Conn, error) {
	secretValue, err := dbCredentialsCache.GetSecretString(os.Getenv("SECRET_NAME"))
	if err != nil {
		return nil, err
	}

	var storedSecret storedSecret

	err = json.Unmarshal([]byte(secretValue), &storedSecret)
	if err != nil {
		return nil, err
	}
	return makeConnection(storedSecret)
}

// postgres://auction_app:uT%3A5n_%21E%23DF%23cZ-t6%23HIh%3CuC7Eol@file-upload-db.cd8cmm6ks70a.ap-south-1.rds.amazonaws.com:5432/auction_db?sslmode=require

func makeConnection(secret storedSecret) (*pgx.Conn, error) {
	urlValue := &url.URL{
		Scheme:   "postgres",
		User:     url.UserPassword(secret.Username, secret.Password),
		Host:     os.Getenv("DB_HOST") + ":" + os.Getenv("DB_PORT"),
		Path:     os.Getenv("DB_NAME"),
		RawQuery: "sslmode=require",
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	return pgx.Connect(ctx, urlValue.String())
}
