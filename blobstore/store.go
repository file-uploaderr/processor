package blobstore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"go.temporal.io/sdk/temporal"
)

type BlobStore struct {
	client     *s3.Client
	bucketName string
}

type FileObject struct {
	ObjectKey string
	ID        int64
	SHA256    string
}

func New() (BlobStore, error) {
	ctx := context.Background()
	sdkConfig, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return BlobStore{}, err
	}
	s3Client := s3.NewFromConfig(sdkConfig)
	fmt.Println(s3Client)
	return BlobStore{
		client:     s3Client,
		bucketName: os.Getenv("BUCKET_NAME"),
	}, nil
}

func (b *BlobStore) Verify(ctx context.Context, file FileObject) (bool, error) {
	out, err := b.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: &b.bucketName,
		Key:    &file.ObjectKey,
	})
	if err != nil {
		var noKey *types.NoSuchKey
		var noBucket *types.NoSuchBucket
		if errors.As(err, &noKey) {
			return false, temporal.NewNonRetryableApplicationError(fmt.Sprintf("object %s not found", file.ObjectKey), "ObjectNotFound", err)
		}

		if errors.As(err, &noBucket) {
			return false, temporal.NewNonRetryableApplicationError(fmt.Sprintf("bucket %s not found", b.bucketName), "BucketNotFound", err)
		}

		return false, err
	}

	defer out.Body.Close()

	hash := sha256.New()
	_, err = io.Copy(hash, out.Body)
	if err != nil {
		return false, fmt.Errorf("Error while reading file:%v", err)
	}

	got := hex.EncodeToString(hash.Sum(nil))
	if !strings.EqualFold(got, file.SHA256) {
		return false, nil
	}
	return true, nil
}
