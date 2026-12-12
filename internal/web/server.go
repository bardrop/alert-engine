// Package web holds the HTTP plumbing shared by every domain: the gin engine,
// its middleware chain and the JSON error shape.
package web

import (
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
)

// maxBodyBytes bounds every request body; the largest legit body is an eval tick batch.
const maxBodyBytes = 8 << 20

// NewRouter returns a gin engine with an explicit middleware chain:
// panic recovery, request logging, a body check, then a request body limit.
func NewRouter(log *slog.Logger) *gin.Engine {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(ClientLog(log))
	r.Use(Recover(log), RequestLog(log), NoBody(), BodyLimit(maxBodyBytes))
	r.GET("/healthz", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	})
	r.NoRoute(func(c *gin.Context) {
		Error(c, http.StatusNotFound, "no route %s %s; see GET /openapi.json for the API", c.Request.Method, c.Request.URL.Path)
	})
	return r
}

// Error aborts the request with {"error": "..."}. The message should say what is
// wrong and how to fix it, because people and AI agents both read it.
func Error(c *gin.Context, status int, format string, args ...any) {
	c.AbortWithStatusJSON(status, gin.H{"error": fmt.Sprintf(format, args...)})
}

// Internal answers 500 and keeps err for the request log; the client sees
// no internals.
func Internal(c *gin.Context, err error) {
	_ = c.Error(err)
	Error(c, http.StatusInternalServerError, "internal error; retry, and report it if it persists")
}

// FormatTime writes API times: RFC 3339 in UTC with milliseconds, for example
// 2026-12-12T15:00:00.480Z.
func FormatTime(t time.Time) string {
	return t.UTC().Format("2006-01-02T15:04:05.000Z07:00")
}

// ParseTime reads a time from a request: RFC 3339 (any fraction, Z or an
// offset), a date, or unix seconds or milliseconds. "" is the zero time. A
// "+" sent unescaped in a query string arrives as a space; that is repaired.
func ParseTime(s string) (time.Time, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return time.Time{}, nil
	}
	if t, err := time.Parse(time.RFC3339Nano, strings.Replace(s, " ", "+", 1)); err == nil {
		return t.UTC(), nil
	}
	if t, err := time.Parse(time.DateOnly, s); err == nil {
		return t, nil
	}
	if f, err := strconv.ParseFloat(s, 64); err == nil && f >= 0 && !math.IsInf(f, 0) {
		if f > 1e11 { // milliseconds
			return time.UnixMilli(int64(f)).UTC(), nil
		}
		sec, frac := math.Modf(f)
		return time.Unix(int64(sec), int64(frac*1e9)).UTC(), nil
	}
	return time.Time{}, fmt.Errorf("%q is not a time", s)
}
