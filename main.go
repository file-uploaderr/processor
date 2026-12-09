package main

import (
	"fmt"
	"os"

	"github.com/aws/aws-secretsmanager-caching-go/v2/secretcache"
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
	fmt.Println("In main.go before environment load")
	err := godotenv.Load()
	fmt.Println("in main.go after env load")
	maybeDie(err, "No .env found, when using environment variables:%v", err)
	blobStore, err := blobstore.New()
	maybeDie(err, "Cannot create blob store:%v\n", err)

	// todo manage secretCache when secret expires in the middle of running application
	secretCache, err := secretcache.New()
	maybeDie(err, "Cannot obtain secret for db connection:%v", err)
	dbOperation, err := datastore.New(secretCache)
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
