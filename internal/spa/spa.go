// Package spa serves a go:embed-ed single-page application bundle.
//
// The admin console uses it for SPA fallback, path normalization, cache policy
// and method handling. Keeping these independent of go:embed makes them
// testable with an in-memory filesystem.
package spa

import (
	"bytes"
	"compress/gzip"
	"io/fs"
	"mime"
	"net/http"
	"path"
	"strconv"
	"strings"
	"sync"
)

// minGzipBytes keeps tiny files (the shell, small JSON manifests) out of the
// compressor: the gzip header alone can be larger than the payload.
const minGzipBytes = 512

// Handler serves files from fsys for requests beneath prefix, which must end
// with "/". shell names the SPA entry document inside fsys; it is a parameter
// because the bundler names the output after its source file.
//
// Unknown paths without a file extension fall back to the shell so that
// client-side routes survive a reload. Unknown paths that look like assets
// (i.e. carry an extension) stay 404s rather than being answered with HTML,
// which would turn a missing stylesheet into a confusing MIME error.
//
// Compressible assets are served with gzip when the client asks for it: the
// bundle is ~2.4 MB of JS/CSS and this binary is usually reached directly (no
// reverse proxy in front), so the compressed transfer is ~640 KB instead of
// 2.4 MB. The compressed bytes are cached in memory because the embedded FS
// never changes.
func Handler(fsys fs.FS, prefix, shell string) http.Handler {
	var gzCache sync.Map // file name -> []byte (gzip-compressed content)
	compressed := func(name string, content []byte) ([]byte, error) {
		if cached, ok := gzCache.Load(name); ok {
			return cached.([]byte), nil
		}
		var buf bytes.Buffer
		zw, err := gzip.NewWriterLevel(&buf, gzip.DefaultCompression)
		if err != nil {
			return nil, err
		}
		if _, err := zw.Write(content); err != nil {
			return nil, err
		}
		if err := zw.Close(); err != nil {
			return nil, err
		}
		gz := buf.Bytes()
		gzCache.Store(name, gz)
		return gz, nil
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		name := strings.TrimPrefix(r.URL.Path, prefix)
		name = strings.TrimPrefix(path.Clean("/"+name), "/")
		if name == "." || name == "" {
			name = shell
		}
		file, statErr := fs.Stat(fsys, name)
		if statErr != nil || file.IsDir() {
			if path.Ext(name) != "" {
				http.NotFound(w, r)
				return
			}
			name = shell
		}
		content, readErr := fs.ReadFile(fsys, name)
		if readErr != nil {
			http.Error(w, "web UI unavailable", http.StatusInternalServerError)
			return
		}
		contentType := mime.TypeByExtension(path.Ext(name))
		if contentType != "" {
			w.Header().Set("Content-Type", contentType)
		}
		if name == shell {
			// The shell must never be cached: it names the hashed asset files,
			// so a stale shell points at assets that no longer exist.
			w.Header().Set("Cache-Control", "no-cache")
		} else {
			// Everything else is content-addressed by the bundler.
			w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
		}
		w.Header().Set("X-Content-Type-Options", "nosniff")

		compressible := isCompressible(contentType)
		if compressible {
			// Even uncompressed answers advertise the negotiation so shared
			// caches keep the two variants apart.
			w.Header().Add("Vary", "Accept-Encoding")
		}
		if r.Method == http.MethodGet && compressible && len(content) >= minGzipBytes &&
			acceptsGzip(r.Header.Get("Accept-Encoding")) {
			if gz, err := compressed(name, content); err == nil {
				w.Header().Set("Content-Encoding", "gzip")
				w.Header().Set("Content-Length", strconv.Itoa(len(gz)))
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(gz)
				return
			}
		}

		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodGet {
			_, _ = w.Write(content)
		}
	})
}

// isCompressible reports whether a Content-Type is worth gzipping. The bundle
// only ships HTML/CSS/JS/SVG/JSON, but the MIME types arrive with parameters
// (e.g. "text/javascript; charset=utf-8"), so match on the bare type.
func isCompressible(contentType string) bool {
	mediaType := contentType
	if i := strings.IndexByte(mediaType, ';'); i >= 0 {
		mediaType = mediaType[:i]
	}
	mediaType = strings.ToLower(strings.TrimSpace(mediaType))
	if strings.HasPrefix(mediaType, "text/") {
		return true
	}
	switch mediaType {
	case "application/javascript", "application/json", "application/xml",
		"application/wasm", "image/svg+xml":
		return true
	}
	return false
}

// acceptsGzip parses an Accept-Encoding header. A bare "gzip" token, or
// "gzip" with a positive q value, accepts it; "gzip;q=0" explicitly refuses.
func acceptsGzip(header string) bool {
	for _, part := range strings.Split(header, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		encoding, params, _ := strings.Cut(part, ";")
		if !strings.EqualFold(strings.TrimSpace(encoding), "gzip") {
			continue
		}
		for _, p := range strings.Split(params, ";") {
			p = strings.TrimSpace(p)
			if !strings.HasPrefix(strings.ToLower(p), "q=") {
				continue
			}
			if v, err := strconv.ParseFloat(strings.TrimSpace(p[2:]), 64); err == nil && v <= 0 {
				return false
			}
		}
		return true
	}
	return false
}
