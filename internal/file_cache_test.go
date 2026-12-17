package internal

import (
	"container/list"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// fakeS3 serves ranged GETs of an object whose byte i is byte(i % 251).
func fakeS3(t testing.TB, size uint64) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var start, end uint64
		if _, err := fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if end >= size {
			end = size - 1
		}
		body := make([]byte, end-start+1)
		for i := range body {
			body[i] = byte((start + uint64(i)) % 251)
		}
		w.Header().Set("Content-Length", fmt.Sprint(len(body)))
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, size))
		w.WriteHeader(http.StatusPartialContent)
		w.Write(body)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func resetFileCacheGlobals(t testing.TB, chunkSize, minChunks, maxChunksCap, perFile uint32) {
	oldSize, oldMin, oldMax, oldPer, oldAhead := RcChunkSize, RcMinChunks, RcMaxChunks, RcChunksPerFile, RcReadAheadCount
	RcChunkSize, RcMinChunks, RcMaxChunks, RcChunksPerFile, RcReadAheadCount = chunkSize, minChunks, maxChunksCap, perFile, 1
	clearFileCache()
	t.Cleanup(func() {
		clearFileCache() // stop leftover (read-ahead) downloads before restoring globals they read
		RcChunkSize, RcMinChunks, RcMaxChunks, RcChunksPerFile, RcReadAheadCount = oldSize, oldMin, oldMax, oldPer, oldAhead
		clearFileCache()
	})
}

// clearFileCache empties the global cache, aborting and waiting for the
// downloads of the chunks it held.
func clearFileCache() {
	cacheMu.Lock()
	old := buffers
	buffers = make(map[string]*S3ReadBuffer)
	lru = list.New()
	maxChunks, desiredMaxChunks = RcMinChunks, RcMinChunks
	cacheMu.Unlock()
	for _, b := range old {
		<-b.ready
		b.freeBuffer()
	}
}

// Several handles on the same file share chunks through the global cache, but
// fh.mu only serializes reads per handle. Concurrent misses on the same chunk
// used to panic in pushToLru (MoveToFront on a nil lruElem).
func TestFileCacheConcurrentHandlesSameFile(t *testing.T) {
	// cache big enough that nothing is evicted: isolates the miss/insert race
	concurrentReads(t, 128, 128, 128)
}

// Same, with a cache much smaller than the file so getBuffer evictions race
// with reads. Each open adds 8 to desiredMaxChunks (2+8*8=66); each Release
// takes 15, so the 4th Release shrinks maxChunks to 6 and evicts while the
// handles doing more passes are still reading.
func TestFileCacheConcurrentHandlesEviction(t *testing.T) {
	concurrentReads(t, 2, 8, 15)
}

func concurrentReads(t *testing.T, minChunks, maxChunksCap, perFile uint32) {
	const chunk = 16 * 1024
	const nChunks = 64
	const size = uint64(chunk * nChunks)
	const handles = 8
	resetFileCacheGlobals(t, chunk, minChunks, maxChunksCap, perFile)

	srv := fakeS3(t, size)
	fs := &Goofys{bucket: "bucket", flags: &FlagStorage{}}
	fs.s3 = s3.New(s3.Options{
		BaseEndpoint: aws.String(srv.URL),
		UsePathStyle: true,
		Region:       "us-east-1",
		Credentials:  aws.AnonymousCredentials{},
	})
	name := "file"
	inode := &Inode{Name: &name, fs: fs}
	inode.Attributes.Size = size

	var wg sync.WaitGroup
	errs := make(chan error, handles)
	for h := 0; h < handles; h++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			fh, _ := inode.OpenFile()
			defer fh.Release()
			buf := make([]byte, 4096)
			// h+1 passes: handles release at different times
			for pass := 0; pass <= h; pass++ {
				for off := int64(0); off < int64(size); off += int64(len(buf)) {
					n, err := fh.ReadFile(off, buf)
					if err != nil {
						errs <- fmt.Errorf("read at %d: %v", off, err)
						return
					}
					for i := 0; i < n; i++ {
						if buf[i] != byte((uint64(off)+uint64(i))%251) {
							errs <- fmt.Errorf("bad byte at %d", off+int64(i))
							return
						}
					}
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}
