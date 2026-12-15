package httpapi

import (
	"bytes"
	"compress/flate"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
)

// errBodyEncoding marks a request body we could not decode because of its
// Content-Encoding; callers answer 400 instead of pretending the client timed
// out.
var errBodyEncoding = errors.New("request body content-encoding is not supported")

// readRelayBody reads a relay request body, transparently undoing
// Content-Encoding: gzip / deflate.
//
// Compressed request bodies used to fail with "invalid JSON": the relay decoded
// the gzip stream as if it were text. Clients that compress large prompts (long
// agent transcripts, image payloads) therefore could not use the gateway at
// all. The size limit applies to the decoded body as well, so a small archive
// cannot inflate past max_request_body_bytes.
func readRelayBody(r *http.Request, limit int64) ([]byte, error) {
	raw, err := io.ReadAll(http.MaxBytesReader(nil, r.Body, limit))
	if err != nil {
		return nil, err
	}
	encoding := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Encoding")))
	if encoding == "" || encoding == "identity" {
		return raw, nil
	}
	var reader io.Reader
	switch encoding {
	case "gzip", "x-gzip":
		unzipped, err := gzip.NewReader(bytes.NewReader(raw))
		if err != nil {
			return nil, fmt.Errorf("%w: gzip: %v", errBodyEncoding, err)
		}
		defer unzipped.Close()
		reader = unzipped
	case "deflate":
		inflated := flate.NewReader(bytes.NewReader(raw))
		defer inflated.Close()
		reader = inflated
	default:
		return nil, fmt.Errorf("%w: %q (send the body uncompressed, or gzip it)", errBodyEncoding, encoding)
	}
	decoded, err := io.ReadAll(io.LimitReader(reader, limit+1))
	if err != nil {
		return nil, fmt.Errorf("%w: %s: %v", errBodyEncoding, encoding, err)
	}
	if int64(len(decoded)) > limit {
		return nil, &http.MaxBytesError{Limit: limit}
	}
	// What we forward is plain JSON again, so the header and the length of the
	// compressed stream must not travel with it.
	r.Header.Del("Content-Encoding")
	r.Header.Del("Content-Length")
	return decoded, nil
}

// readBodyOrReject reads a relay body and answers the request itself when it
// cannot be read or decoded. ok=false means the response is already written.
func (h *RelayHandler) readBodyOrReject(w http.ResponseWriter, r *http.Request, limit int64) ([]byte, bool) {
	body, err := readRelayBody(r, limit)
	if err != nil {
		if errors.Is(err, errBodyEncoding) {
			writeError(w, http.StatusBadRequest, err.Error())
			return nil, false
		}
		h.rejectBodyRead(w, r, limit, err)
		return nil, false
	}
	return body, true
}
