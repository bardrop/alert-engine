package web

import (
	"log/slog"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
)

// Recover turns a panic into a JSON 500 and logs it.
func Recover(log *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		defer func() {
			if v := recover(); v != nil {
				log.Error("panic in handler", "path", c.Request.URL.Path, "panic", v)
				Error(c, http.StatusInternalServerError, "internal error")
			}
		}()
		c.Next()
	}
}

// RequestLog logs one line per request after it is served: at debug, so
// the log is not one line per call, but as an error for a handler error and
// as a warning for any other 5xx.
func RequestLog(log *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()
		level := slog.LevelDebug // a line per request would flood the log under load
		attrs := []any{
			"method", c.Request.Method,
			"path", c.Request.URL.Path,
			"status", c.Writer.Status(),
			"ms", time.Since(start).Milliseconds(),
		}
		switch {
		case len(c.Errors) > 0:
			level = slog.LevelError
			attrs = append(attrs, "error", c.Errors.String())
		case c.Writer.Status() >= http.StatusInternalServerError:
			level = slog.LevelWarn
		}
		log.Log(c.Request.Context(), level, "http", attrs...)
	}
}

// NoBody answers 400 for a GET, HEAD or DELETE that has a body: no handler
// reads one, so it would be ignored without a word.
func NoBody() gin.HandlerFunc {
	return func(c *gin.Context) {
		switch c.Request.Method {
		case http.MethodGet, http.MethodHead, http.MethodDelete:
			if c.Request.ContentLength != 0 { // -1 is a body of unknown length
				Error(c, http.StatusBadRequest, "%s takes no body; send the request without one, and options in the query string", c.Request.Method)
				return
			}
		}
		c.Next()
	}
}

// BodyLimit caps the request body; reading past it fails and the handler returns 400.
func BodyLimit(n int64) gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, n)
		c.Next()
	}
}
