package projector

import (
	"context"

	"github.com/jackc/pgx/v5"
)

// ApplyOne runs the same validation and effect as a stream batch, without
// its subscription, checkpoint or quarantine. The caller owns the commit.
func ApplyOne(ctx context.Context, tx pgx.Tx, batch Batch, raw []byte) (rejection string, err error) {
	if reason := batch.Add(raw); reason != "" {
		return reason, nil
	}
	return "", batch.Apply(ctx, tx)
}
