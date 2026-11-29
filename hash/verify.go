package hash

import (
	"context"
	"fmt"
	"time"
)

func Verify(ctx context.Context, name string) (string, error) {
	time.Sleep(time.Second * 10)
	return fmt.Sprintf("Verifying sha256...%s", name), nil
}
