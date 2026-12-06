package verification

import (
	"fmt"
	"time"

	"github.com/file-uploaderr/processor/blobstore"
	"github.com/file-uploaderr/processor/datastore"
	"github.com/file-uploaderr/processor/internal/database/fileblob"
	"go.temporal.io/sdk/workflow"
)

func FileWorkflow(ctx workflow.Context, file blobstore.FileObject) (*fileblob.VerifyMultipartFileUploadRow, error) {
	ao := workflow.ActivityOptions{
		StartToCloseTimeout: time.Second * 20,
	}

	ctx = workflow.WithActivityOptions(ctx, ao)

	var blobStore *blobstore.BlobStore
	var isVerified bool
	err := workflow.ExecuteActivity(ctx, blobStore.Verify, file).Get(ctx, &isVerified)
	if err != nil {
		return nil, err
	}

	if !isVerified {
		return nil, fmt.Errorf("File %d cannot be verified", file.ID)
	}
	var dataStore *datastore.DBStore
	var verifiedFileData *fileblob.VerifyMultipartFileUploadRow
	err = workflow.ExecuteActivity(ctx, dataStore.MarkAsVerified, file.ID).Get(ctx, &verifiedFileData)
	if err != nil {
		return nil, err
	}
	return verifiedFileData, nil
}
