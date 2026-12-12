package web

import (
	"crypto/subtle"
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

// RequestLog logs one line per request after it is served.
func RequestLog(log *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()
		level := slog.LevelInfo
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
		case c.Request.URL.Path == "/healthz":
			level = slog.LevelDebug
		}
		log.Log(c.Request.Context(), level, "http", attrs...)
	}
}

// BodyLimit caps the request body; reading past it fails and the handler returns 400.
func BodyLimit(n int64) gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, n)
		c.Next()
	}
}

// BearerAuth requires "Authorization: Bearer <token>". An empty token rejects everyone.
func BearerAuth(token string) gin.HandlerFunc {
	want := []byte("Bearer " + token)
	return func(c *gin.Context) {
		got := []byte(c.GetHeader("Authorization"))
		if token == "" || subtle.ConstantTimeCompare(got, want) != 1 {
			Error(c, http.StatusUnauthorized, "missing or wrong token: send the header Authorization: Bearer <token>")
			return
		}
		c.Next()
	}
}
