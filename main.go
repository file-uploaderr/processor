package main

import (
	"fmt"
	"os"

	"github.com/file-uploaderr/processor/blobstore"
	"github.com/file-uploaderr/processor/datastore"
	"github.com/file-uploaderr/processor/verification"
	"github.com/joho/godotenv"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
)

func die(msg string, args ...any) {
	fmt.Fprintf(os.Stderr, msg+"\n", args...)
	os.Exit(1)
}

func maybeDie(err error, msg string, args ...any) {
	if err != nil {
		die(msg, args...)
	}
}

func main() {
	err := godotenv.Load()
	maybeDie(err, "No .env found, when using environment variables:%v", err)
	blobStore, err := blobstore.New()
	maybeDie(err, "Cannot create blob store:%v\n", err)

	dbOperation, err := datastore.New()
	maybeDie(err, "Cannot create database connection:%v\n", err)
	c, err := client.Dial(client.Options{})
	maybeDie(err, "Unable to connect to temporal:%v\n", err)

	defer c.Close()

	w := worker.New(c, "my-task-queue", worker.Options{})
	w.RegisterWorkflow(verification.FileWorkflow)
	w.RegisterActivity(&blobStore)
	w.RegisterActivity(&dbOperation)

	err = w.Run(worker.InterruptCh())
	maybeDie(err, "Unable to start temporal worker:%v\n", err)
}
