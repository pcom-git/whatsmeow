// Copyright (c) 2026 Whatsmeow contributors
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

package whatsmeow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"time"
)

// uploadBodyFactory gives every attempt an independent cursor over the same
// ciphertext. HTTP may close or finish reading a request body asynchronously:
// seeking a shared reader back to zero would race with that previous attempt.
// ReaderAt (bytes.Reader, os.File, SectionReader) avoids that race and lets the
// caller retain ownership of its temporary file. Other readers keep the old
// single-attempt behavior; do not buffer arbitrary media into memory to retry.
func uploadBodyFactory(data io.Reader, size uint64) (body func() io.ReadCloser, replayable bool) {
	reader, ok := data.(interface {
		io.ReaderAt
		io.Seeker
	})
	if ok && size <= math.MaxInt64 {
		start, err := reader.Seek(0, io.SeekCurrent)
		if err == nil && start >= 0 && start <= math.MaxInt64-int64(size) {
			return func() io.ReadCloser {
				return io.NopCloser(io.NewSectionReader(reader, start, int64(size)))
			}, true
		}
	}
	return func() io.ReadCloser {
		if closer, ok := data.(io.ReadCloser); ok {
			return closer
		}
		return io.NopCloser(data)
	}, false
}

// Only the HTTP transport's TLS handshake timeout is known to happen before
// this request's body is uploaded. Do not retry generic timeouts, EOF, HTTP
// statuses, certificate failures or response decoding errors: delivery may be
// ambiguous, or retrying will not fix them. Keep the original error chain.
func isUploadTLSHandshakeTimeout(err error) bool {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	for cause := err; cause != nil; cause = errors.Unwrap(cause) {
		if timeout, ok := cause.(net.Error); ok && timeout.Timeout() && cause.Error() == "net/http: TLS handshake timeout" {
			return true
		}
	}
	return false
}

func uploadRetryCanceled(lastErr, contextErr error) error {
	if lastErr == nil {
		return contextErr
	}
	return errors.Join(fmt.Errorf("failed to execute request: %w", lastErr), contextErr)
}

// uploadHTTPWithRetry retries the HTTP upload, not encryption or message
// sending. In production delays has two entries (1s, 3s), so at most three
// attempts are made. Its argument also allows deterministic, fast local tests.
func (cli *Client) uploadHTTPWithRetry(ctx context.Context, target string, data io.Reader, size uint64, mediaType MediaType, result *UploadResponse, delays []time.Duration) error {
	if size > math.MaxInt64 {
		return errors.New("upload size exceeds HTTP content length limit")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	newBody, replayable := uploadBodyFactory(data, size)
	var lastErr error
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return uploadRetryCanceled(lastErr, err)
		}
		body := newBody()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, body)
		if err != nil {
			_ = body.Close()
			return fmt.Errorf("failed to prepare request: %w", err)
		}
		req.ContentLength = int64(size)
		if replayable {
			// Preserve replay support for HTTP redirects without exposing a
			// shared cursor or letting HTTP close the caller's source file.
			req.GetBody = func() (io.ReadCloser, error) { return newBody(), nil }
			if size == 0 {
				_ = req.Body.Close()
				req.Body = http.NoBody
				req.GetBody = func() (io.ReadCloser, error) { return http.NoBody, nil }
			}
		}
		origin := cli.getMediaOrigin()
		req.Header.Set("Origin", origin)
		req.Header.Set("Referer", origin+"/")
		if userAgent := cli.getUserAgent(); userAgent != "" {
			req.Header.Set("User-Agent", userAgent)
		}
		started := time.Now()
		response, err := cli.mediaHTTP.Do(req)
		if err == nil {
			if response.StatusCode != http.StatusOK {
				_ = response.Body.Close()
				return fmt.Errorf("upload failed with status code %d", response.StatusCode)
			}
			// Failed parsing must not partially overwrite encryption metadata.
			candidate := *result
			decodeErr := json.NewDecoder(response.Body).Decode(&candidate)
			_ = response.Body.Close()
			if decodeErr != nil {
				return fmt.Errorf("failed to parse upload response: %w", decodeErr)
			}
			*result = candidate
			if attempt > 0 && cli.Log != nil {
				cli.Log.Infof("Media upload succeeded: type=%s bytes=%d attempt=%d elapsed=%s", mediaType, size, attempt+1, time.Since(started))
			}
			return nil
		}
		if response != nil && response.Body != nil {
			_ = response.Body.Close()
		}
		lastErr = err
		if ctx.Err() != nil {
			return uploadRetryCanceled(lastErr, ctx.Err())
		}
		if !replayable || !isUploadTLSHandshakeTimeout(err) || attempt >= len(delays) {
			return fmt.Errorf("failed to execute request: %w", err)
		}
		if cli.Log != nil {
			// Never log the authenticated upload URL, keys, hashes or payload.
			cli.Log.Warnf("Retrying TLS handshake timeout: type=%s bytes=%d attempt=%d elapsed=%s delay=%s", mediaType, size, attempt+1, time.Since(started), delays[attempt])
		}
		timer := time.NewTimer(delays[attempt])
		select {
		case <-ctx.Done():
			timer.Stop()
			return uploadRetryCanceled(lastErr, ctx.Err())
		case <-timer.C:
		}
	}
}
