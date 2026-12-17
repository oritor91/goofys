package internal

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// benchHit measures cache-hit reads (data already cached) from parallel
// handles on one file: the path that pays for cache synchronization.
func benchHit(b *testing.B, readSize int) {
	const chunk = 1 << 20
	const nChunks = 16
	const size = uint64(chunk * nChunks)
	resetFileCacheGlobals(b, chunk, 64, 64, 64)
	srv := fakeS3(b, size)
	fs := &Goofys{bucket: "bucket", flags: &FlagStorage{}}
	fs.s3 = s3.New(s3.Options{BaseEndpoint: aws.String(srv.URL), UsePathStyle: true, Region: "us-east-1", Credentials: aws.AnonymousCredentials{}})
	name := "file"
	inode := &Inode{Name: &name, fs: fs}
	inode.Attributes.Size = size
	warm, _ := inode.OpenFile()
	buf := make([]byte, chunk)
	for off := int64(0); off < int64(size); off += chunk {
		if _, err := warm.ReadFile(off, buf); err != nil {
			b.Fatal(err)
		}
	}
	b.SetBytes(int64(readSize))
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		fh, _ := inode.OpenFile()
		p := make([]byte, readSize)
		off := int64(0)
		for pb.Next() {
			if _, err := fh.ReadFile(off, p); err != nil {
				b.Error(err)
				return
			}
			off = (off + int64(readSize)) % int64(size-uint64(readSize))
		}
	})
}

func BenchmarkFileCacheHit4K(b *testing.B)   { benchHit(b, 4096) }
func BenchmarkFileCacheHit128K(b *testing.B) { benchHit(b, 128*1024) }
