// Package ui serves the trader's page, its font, the API description agents
// read, and that description shown with Swagger UI.
package ui

import (
	"bytes"
	"compress/gzip"
	_ "embed"
	"net/http"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"
)

// swaggerUIVersion is the release of swagger-ui-dist in static/swagger. Its
// files are served under /docs/<version>/, so browsers may keep them for good.
const swaggerUIVersion = "5.36.0"

var (
	//go:embed static/index.html
	page []byte
	//go:embed static/openapi.json
	openAPI []byte
	//go:embed static/fonts/montserrat-latin.woff2
	font []byte
	//go:embed static/fonts/OFL.txt
	fontLicense []byte
	//go:embed static/docs.html
	docsPage []byte
	//go:embed static/docs-start.js
	docsStart []byte
	//go:embed static/swagger/swagger-ui-bundle.js
	swaggerBundle []byte
	//go:embed static/swagger/swagger-ui.css
	swaggerCSS []byte
)

// Controller serves the embedded files.
type Controller struct{}

// NewController returns a Controller.
func NewController() *Controller { return &Controller{} }

// Register adds GET /, GET /openapi.json, the page's font under /fonts, and
// the API docs at /docs. The pages load nothing from other origins, so the
// font and Swagger UI are served here.
func (ctl *Controller) Register(r *gin.RouterGroup) {
	r.GET("/", func(c *gin.Context) { c.Data(http.StatusOK, "text/html; charset=utf-8", page) })
	r.GET("/openapi.json", func(c *gin.Context) { c.Data(http.StatusOK, "application/json", openAPI) })
	r.GET("/fonts/montserrat-latin.woff2", func(c *gin.Context) {
		c.Header("Cache-Control", "public, max-age=31536000, immutable")
		c.Data(http.StatusOK, "font/woff2", font)
	})
	r.GET("/fonts/OFL.txt", func(c *gin.Context) { c.Data(http.StatusOK, "text/plain; charset=utf-8", fontLicense) })

	swagger := "/docs/" + swaggerUIVersion
	docs := bytes.ReplaceAll(docsPage, []byte("{{swagger-ui}}"), []byte(swagger))
	r.GET("/docs", func(c *gin.Context) { c.Data(http.StatusOK, "text/html; charset=utf-8", docs) })
	r.GET("/docs/start.js", func(c *gin.Context) { c.Data(http.StatusOK, "text/javascript; charset=utf-8", docsStart) })
	r.GET(swagger+"/swagger-ui-bundle.js", fixed("text/javascript; charset=utf-8", swaggerBundle))
	r.GET(swagger+"/swagger-ui.css", fixed("text/css; charset=utf-8", swaggerCSS))
}

// fixed serves a file that never changes under its path: gzipped to browsers
// that take it, and cached for a year.
func fixed(contentType string, body []byte) gin.HandlerFunc {
	zipped := gzipped(body)
	return func(c *gin.Context) {
		c.Header("Cache-Control", "public, max-age=31536000, immutable")
		c.Header("Vary", "Accept-Encoding")
		if takesGzip(c.GetHeader("Accept-Encoding")) {
			c.Header("Content-Encoding", "gzip")
			c.Data(http.StatusOK, contentType, zipped)
			return
		}
		c.Data(http.StatusOK, contentType, body)
	}
}

// gzipped returns body compressed with gzip.
func gzipped(body []byte) []byte {
	var buf bytes.Buffer
	zw, err := gzip.NewWriterLevel(&buf, gzip.BestCompression)
	if err == nil {
		_, err = zw.Write(body)
	}
	if err == nil {
		err = zw.Close()
	}
	if err != nil {
		panic("ui: gzip: " + err.Error()) // a valid level and an in-memory buffer cannot fail
	}
	return buf.Bytes()
}

// takesGzip reports whether an Accept-Encoding header allows gzip: it lists
// gzip with no q, or with a q above 0.
func takesGzip(accept string) bool {
	for part := range strings.SplitSeq(accept, ",") {
		name, params, _ := strings.Cut(part, ";")
		if !strings.EqualFold(strings.TrimSpace(name), "gzip") {
			continue
		}
		key, value, ok := strings.Cut(params, "=")
		if !ok || !strings.EqualFold(strings.TrimSpace(key), "q") {
			return true
		}
		q, err := strconv.ParseFloat(strings.TrimSpace(value), 64)
		return err != nil || q > 0
	}
	return false
}
