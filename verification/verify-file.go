package verification

import (
	"time"

	"github.com/file-uploaderr/processor/blobstore"
	"github.com/file-uploaderr/processor/datastore"
	"github.com/file-uploaderr/processor/internal/database/fileblob"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

var maxRetryAttempts = &temporal.RetryPolicy{
	MaximumAttempts: 6,
}

func FileWorkflow(ctx workflow.Context, file blobstore.FileObject) (*datastore.VerificationResult, error) {
	verifyActivityOptions := workflow.ActivityOptions{
		StartToCloseTimeout: time.Minute * 180,
		RetryPolicy:         maxRetryAttempts,
		HeartbeatTimeout:    3 * time.Second,
	}

	verifyCtx := workflow.WithActivityOptions(ctx, verifyActivityOptions)

	var blobStore *blobstore.BlobStore
	var isVerified bool
	err := workflow.ExecuteActivity(verifyCtx, blobStore.Verify, file).Get(verifyCtx, &isVerified)
	if err != nil {
		return nil, err
	}

	if !isVerified {
		return &datastore.VerificationResult{
			IsVerified: false,
		}, nil
	}
	var dataStore *datastore.DBStore
	var verifiedFileData fileblob.VerifyMultipartFileUploadRow
	markAsVerifiedActivityOptions := workflow.ActivityOptions{
		StartToCloseTimeout: time.Second * 4,
		RetryPolicy:         maxRetryAttempts,
	}
	markVerfiedCtx := workflow.WithActivityOptions(ctx, markAsVerifiedActivityOptions)
	err = workflow.ExecuteActivity(markVerfiedCtx, dataStore.MarkAsVerified, file.ID).Get(markVerfiedCtx, &verifiedFileData)
	if err != nil {
		return nil, err
	}
	return &datastore.VerificationResult{
		IsVerified:                   true,
		VerifyMultipartFileUploadRow: &verifiedFileData,
	}, nil
}
