package httpapi

import (
	"net/http"
	"os"
	"path/filepath"
	"strings"
)

// WithStatic serves static frontend files from dir, falling back to index.html
// for unmatched non-API routes so the SPA can handle navigation.
func WithStatic(next http.Handler, dir string) http.Handler {
	fs := http.FileServer(http.Dir(dir))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/api/") || r.URL.Path == "/healthz" {
			next.ServeHTTP(w, r)
			return
		}
		path := filepath.Join(dir, filepath.Clean("/"+r.URL.Path))
		if info, err := os.Stat(path); err == nil && !info.IsDir() {
			fs.ServeHTTP(w, r)
			return
		}
		// Fallback to index.html for SPA routes.
		http.ServeFile(w, r, filepath.Join(dir, "index.html"))
	})
}
