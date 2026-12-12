// Package ui serves the trader's page and the API description agents read.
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
)

// Controller serves the embedded files.
type Controller struct{}

// NewController returns a Controller.
func NewController() *Controller { return &Controller{} }

// Register adds GET / and GET /openapi.json.
func (ctl *Controller) Register(r *gin.RouterGroup) {
	r.GET("/", func(c *gin.Context) { c.Data(http.StatusOK, "text/html; charset=utf-8", page) })
	r.GET("/openapi.json", func(c *gin.Context) { c.Data(http.StatusOK, "application/json", openAPI) })
}
