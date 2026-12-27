package blobstore

import (
	"context"
	"crypto/sha256"
	"encoding"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"go.temporal.io/sdk/activity"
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

func New(ctx context.Context, bucketName string) (BlobStore, error) {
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

type verificationProgress struct {
	Offset    int64
	HashState []byte
	ETag      string
}

// todo add progress percentage of verification
// todo get multiple object range request concurrently
func (b *BlobStore) Verify(ctx context.Context, file FileObject) (bool, error) {
	hash := sha256.New()
	objectInput := &s3.GetObjectInput{
		Bucket: &b.bucketName,
		Key:    &file.ObjectKey,
	}
	var progress verificationProgress
	if activity.HasHeartbeatDetails(ctx) {
		if err := activity.GetHeartbeatDetails(ctx, &progress); err == nil && len(progress.HashState) > 0 {
			hash = setupProgress(hash, &progress, objectInput)
		}
	}

	objectReader, err := b.client.GetObject(ctx, objectInput)
	if err != nil {
		return createObjectReaderErr(objectErrInput{err: err, progressOffset: progress.Offset, h: hash, bucketName: b.bucketName, FileObject: file})
	}
	defer objectReader.Body.Close()

	if progress.ETag == "" && objectReader.ETag != nil {
		progress.ETag = *objectReader.ETag
	}

	buf := make([]byte, 1<<20)
	for {
		n, readErr := objectReader.Body.Read(buf)
		if n > 0 {
			hash.Write(buf[:n])

			progress.Offset += int64(n)
			state, stateErr := hash.(encoding.BinaryMarshaler).MarshalBinary()

			if stateErr != nil {
				return false, fmt.Errorf("cannot marshal the hash state:%v", err)
			}
			progress.HashState = state
			activity.RecordHeartbeat(ctx, progress)
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				break
			}
			return false, fmt.Errorf("error while reading object:%v", readErr)
		}

		select {
		case <-ctx.Done():
			return false, ctx.Err()
		default:
		}

	}
	sha256Hex := hex.EncodeToString(hash.Sum(nil))

	return strings.EqualFold(sha256Hex, file.SHA256), nil
}

func setupProgress(createdHash hash.Hash, progress *verificationProgress, objectInput *s3.GetObjectInput) hash.Hash {
	if err := createdHash.(encoding.BinaryUnmarshaler).UnmarshalBinary(progress.HashState); err != nil {
		createdHash = sha256.New()
		*progress = verificationProgress{}
	}

	objectInput.Range = aws.String(fmt.Sprintf("bytes=%d-", progress.Offset))

	if progress.ETag != "" {
		objectInput.IfMatch = &progress.ETag
	}
	return createdHash
}

type objectErrInput struct {
	err            error
	progressOffset int64
	h              hash.Hash
	FileObject
	bucketName string
}

func createObjectReaderErr(objectErr objectErrInput) (bool, error) {
	var noKey *types.NoSuchKey
	var noBucket *types.NoSuchBucket
	if errors.As(objectErr.err, &noKey) {
		return false, temporal.NewNonRetryableApplicationError(fmt.Sprintf("object %s not found", objectErr.ObjectKey), "ObjectNotFound", objectErr.err)
	}

	if errors.As(objectErr.err, &noBucket) {
		return false, temporal.NewNonRetryableApplicationError(fmt.Sprintf("bucket %s not found", objectErr.bucketName), "BucketNotFound", objectErr.err)
	}
	var apiErr smithy.APIError
	if objectErr.progressOffset > 0 && errors.As(objectErr.err, &apiErr) && apiErr.ErrorCode() == "InvalidRange" {
		sha256Hex := hex.EncodeToString(objectErr.h.Sum(nil))
		return strings.EqualFold(sha256Hex, objectErr.SHA256), nil
	}
	return false, fmt.Errorf("cannot get object from source:%v", objectErr.err)
}
