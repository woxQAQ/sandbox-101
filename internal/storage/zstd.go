package storage

import (
	"errors"
	"io"

	"github.com/klauspost/compress/zstd"
)

// Pure-Go window-bounded zstd decompression bounds and OCI/Docker layer media
// types supported inside the offline unpack worker.
const (
	DefaultZstdMaxWindowBytes = 128 << 20

	zstdMagic                   = "\x28\xb5\x2f\xfd"
	mediaTypeOCILayerTarZstd    = "application/vnd.oci.image.layer.v1.tar+zstd"
	mediaTypeDockerLayerTarZstd = "application/vnd.docker.image.rootfs.diff.tar.zstd"
)

// newBoundedZstdDecoder returns a single-concurrency, low-memory pure-Go zstd
// streaming decoder whose maximum sliding window is hard-capped at
// maxWindowBytes (defaulting to and never exceeding DefaultZstdMaxWindowBytes)
// so hostile zstd frame headers cannot exhaust the 512 MiB unpack worker limit.
func newBoundedZstdDecoder(r io.Reader, maxWindowBytes int) (*zstd.Decoder, error) {
	if maxWindowBytes == 0 {
		maxWindowBytes = DefaultZstdMaxWindowBytes
	}
	if maxWindowBytes < zstd.MinWindowSize || maxWindowBytes > DefaultZstdMaxWindowBytes {
		return nil, errors.New("invalid zstd window limit")
	}
	return zstd.NewReader(r,
		zstd.WithDecoderConcurrency(1),
		zstd.WithDecoderLowmem(true),
		zstd.WithDecoderMaxWindow(uint64(maxWindowBytes)),
		zstd.WithDecoderMaxMemory(uint64(maxWindowBytes)),
		zstd.WithDecodeBuffersBelow(0),
	)
}
