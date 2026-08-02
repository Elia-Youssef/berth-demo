package console

import (
	"embed"
	"io/fs"
	"net/http"
)

//go:embed assets/index.html assets/berth.css assets/berth.js
var assets embed.FS

// Handler serves the fixed, embedded operations-console surface.
type Handler struct {
	assets map[string]asset
}

type asset struct {
	contentType string
	body        []byte
}

// NewHandler constructs the static console handler.
func NewHandler() *Handler {
	return &Handler{assets: map[string]asset{
		"/":                 loadAsset("assets/index.html", "text/html; charset=utf-8"),
		"/assets/berth.css": loadAsset("assets/berth.css", "text/css; charset=utf-8"),
		"/assets/berth.js":  loadAsset("assets/berth.js", "application/javascript; charset=utf-8"),
	}}
}

func loadAsset(name, contentType string) asset {
	body, err := fs.ReadFile(assets, name)
	if err != nil {
		panic(err)
	}
	return asset{contentType: contentType, body: body}
}

// ServeHTTP serves only GET and HEAD requests for the three fixed asset paths.
func (h *Handler) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	if h == nil || writer == nil || request == nil {
		return
	}
	entry, found := h.assets[request.URL.Path]
	if !found || request.URL.RawPath != "" {
		http.NotFound(writer, request)
		return
	}
	if request.Method != http.MethodGet && request.Method != http.MethodHead {
		writer.Header().Set("Allow", "GET, HEAD")
		http.Error(writer, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	writer.Header().Set("Content-Type", entry.contentType)
	writer.Header().Set("X-Content-Type-Options", "nosniff")
	writer.Header().Set("X-Frame-Options", "DENY")
	writer.Header().Set("Referrer-Policy", "no-referrer")
	writer.Header().Set("Cross-Origin-Resource-Policy", "same-origin")
	writer.Header().Set("Content-Security-Policy", "default-src 'self'; connect-src 'self'; img-src 'self'; style-src 'self'; script-src 'self'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'")
	// The console is embedded in the binary. Do not let a browser pair a
	// newly rebuilt document with JavaScript or CSS from an older process.
	writer.Header().Set("Cache-Control", "no-store")
	writer.Header().Set("Content-Length", stringLength(len(entry.body)))
	writer.WriteHeader(http.StatusOK)
	if request.Method == http.MethodGet {
		_, _ = writer.Write(entry.body)
	}
}

func stringLength(value int) string {
	const digits = "0123456789"
	if value == 0 {
		return "0"
	}
	var reversed [20]byte
	index := len(reversed)
	for value > 0 {
		index--
		reversed[index] = digits[value%10]
		value /= 10
	}
	return string(reversed[index:])
}
