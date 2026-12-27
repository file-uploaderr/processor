package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/aws/aws-secretsmanager-caching-go/v2/secretcache"
	"github.com/file-uploaderr/processor/blobstore"
	"github.com/file-uploaderr/processor/datastore"
	"github.com/file-uploaderr/processor/datastore/dbconn"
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
	maybeDie(err, "No .env found, when using environment variables:%v\n", err)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	blobStore, err := blobstore.New(ctx, os.Getenv("BUCKET_NAME"))
	maybeDie(err, "Cannot create blob store:%v\n", err)

	// todo manage secretCache when secret expires in the middle of running application
	secretCache, err := secretcache.New(func(c *secretcache.Cache) {
		c.CacheConfig.MaxCacheSize = 1024
		c.CacheConfig.CacheItemTTL = time.Hour.Nanoseconds()
	})
	maybeDie(err, "Cannot obtain secret for db connection:%v", err)

	dbConnPool, err := dbconn.CreateConn(ctx, createPoolSetting(), secretCache)
	maybeDie(err, "Cannot create db connection pool:%v", err)
	defer dbConnPool.Close()
	dbOperation := datastore.New(dbConnPool)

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

func createPoolSetting() dbconn.DBPoolSetting {
	return dbconn.DBPoolSetting{
		ConnSetting: extractConnSettings(),
		ConnPoolSetting: dbconn.ConnPoolSetting{
			MaxConns:              16,
			MaxConnIdleTime:       30 * time.Minute,
			MaxConnLifetime:       time.Hour,
			MaxConnLifetimeJitter: 5 * time.Minute,
			MinConns:              1,
			MinIdleConns:          1,
			HealthCheckPeriod:     time.Minute,
			ConnectTimeout:        time.Second * 5,
			PingTimeout:           5 * time.Second,
		},
	}
}

func extractConnSettings() dbconn.ConnSetting {
	return dbconn.ConnSetting{
		SecretName: new(os.Getenv("SECRET_NAME")),
		HostName:   new(os.Getenv("DB_HOST_NAME")),
		Port:       new(os.Getenv("DB_PORT")),
		DBName:     new(os.Getenv("DB_NAME")),
	}
}
