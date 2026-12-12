package symbol

import (
	"errors"
	"net/http"
	"strconv"
	"unicode/utf8"

	"github.com/gin-gonic/gin"

	"github.com/bardrop/alert-engine/internal/web"
)

const (
	defaultLimit = 10
	maxLimit     = 50
	maxQuery     = 64
	// cacheFor is how long a client may reuse an answer: the list changes
	// once a day.
	cacheFor = "public, max-age=300"
)

// Controller serves the symbol search, for the rule form to pick a symbol
// Twelve Data knows instead of guessing one.
type Controller struct{ catalog *Catalog }

// NewController returns a Controller over catalog.
func NewController(catalog *Catalog) *Controller { return &Controller{catalog: catalog} }

// Register adds the routes to g.
func (c *Controller) Register(g *gin.RouterGroup) {
	g.GET("/symbols", web.AllowQuery("q", "limit"), c.search)
}

func (c *Controller) search(ctx *gin.Context) {
	q := ctx.Query("q")
	switch n := utf8.RuneCountInString(q); {
	case n == 0:
		web.Error(ctx, http.StatusBadRequest, "q: send the start of a symbol, for example ?q=eth")
		return
	case n > maxQuery:
		web.Error(ctx, http.StatusBadRequest, "q: at most %d characters, got %d", maxQuery, n)
		return
	}
	limit := defaultLimit
	if s := ctx.Query("limit"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 || n > maxLimit {
			web.Error(ctx, http.StatusBadRequest, "limit: %q is not a number from 1 to %d; omit it for %d", s, maxLimit, defaultLimit)
			return
		}
		limit = n
	}
	symbols, err := c.catalog.Search(q, limit)
	switch {
	case errors.Is(err, ErrNotLoaded):
		ctx.Header("Retry-After", strconv.Itoa(int(RetryAfter.Seconds())))
		web.Error(ctx, http.StatusServiceUnavailable, "%s; retry in %s", err, RetryAfter)
		return
	case err != nil:
		web.Internal(ctx, err)
		return
	}
	ctx.Header("Cache-Control", cacheFor)
	ctx.JSON(http.StatusOK, gin.H{"symbols": symbols})
}
