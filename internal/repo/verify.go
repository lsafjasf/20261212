package repo

import (
	"context"
	"io"

	"layerhandover/internal/oci"
)

func VerifyReader(ctx context.Context, src io.Reader, want oci.Digest, wantSize int64) error {
	_, err := CopyAndVerify(ctx, io.Discard, src, want, wantSize)
	return err
}
