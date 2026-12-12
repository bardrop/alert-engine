// Package ui serves the trader's page, its font and the API description agents read.
package ui

import (
	_ "embed"
	"net/http"

	"github.com/gin-gonic/gin"
)

var (
	//go:embed static/index.html
	page []byte
	//go:embed static/openapi.json
	openAPI []byte
	//go:embed static/fonts/montserrat-latin.woff2
	font []byte
	//go:embed static/fonts/OFL.txt
	fontLicense []byte
)

// Controller serves the embedded files.
type Controller struct{}

// NewController returns a Controller.
func NewController() *Controller { return &Controller{} }

// Register adds GET /, GET /openapi.json and the page's font under /fonts.
// The page loads nothing from other origins, so the font is served here.
func (ctl *Controller) Register(r *gin.RouterGroup) {
	r.GET("/", func(c *gin.Context) { c.Data(http.StatusOK, "text/html; charset=utf-8", page) })
	r.GET("/openapi.json", func(c *gin.Context) { c.Data(http.StatusOK, "application/json", openAPI) })
	r.GET("/fonts/montserrat-latin.woff2", func(c *gin.Context) {
		c.Header("Cache-Control", "public, max-age=31536000, immutable")
		c.Data(http.StatusOK, "font/woff2", font)
	})
	r.GET("/fonts/OFL.txt", func(c *gin.Context) { c.Data(http.StatusOK, "text/plain; charset=utf-8", fontLicense) })
}
