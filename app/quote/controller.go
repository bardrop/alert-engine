package quote

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"unicode"

	"github.com/gin-gonic/gin"

	"github.com/bardrop/alert-engine/internal/web"
)

const (
	maxSymbols     = 20
	maxSymbolBytes = 32
)

// Controller serves GET /quotes.
type Controller struct{ svc *Service }

// NewController returns a Controller over svc.
func NewController(svc *Service) *Controller { return &Controller{svc: svc} }

// Register adds the route to g.
func (c *Controller) Register(g *gin.RouterGroup) {
	g.GET("/quotes", web.AllowQuery("symbols"), c.list)
}

type quoteJSON struct {
	Symbol string  `json:"symbol"`
	Price  float64 `json:"price"`
	AsOf   string  `json:"as_of"`
}

func (c *Controller) list(ctx *gin.Context) {
	symbols, err := parseSymbols(ctx.Query("symbols"))
	if err != nil {
		web.Error(ctx, http.StatusBadRequest, "%v", err)
		return
	}
	quotes := c.svc.Quotes(ctx.Request.Context(), symbols)
	out := make([]quoteJSON, len(quotes))
	for i, q := range quotes {
		out[i] = quoteJSON{Symbol: q.Symbol, Price: q.Price, AsOf: web.FormatTime(q.AsOf)}
	}
	ctx.JSON(http.StatusOK, gin.H{"quotes": out})
}

// parseSymbols reads "AAPL,EUR/USD": blanks and repeats are dropped.
func parseSymbols(raw string) ([]string, error) {
	var symbols []string
	for sym := range strings.SplitSeq(raw, ",") {
		sym = strings.TrimSpace(sym)
		switch {
		case sym == "" || slices.Contains(symbols, sym):
			continue
		case len(sym) > maxSymbolBytes || strings.ContainsFunc(sym, func(r rune) bool {
			return unicode.IsSpace(r) || unicode.IsControl(r)
		}):
			return nil, fmt.Errorf("symbols: %q is not a symbol; use a ticker such as AAPL or EUR/USD", sym)
		}
		symbols = append(symbols, sym)
	}
	if len(symbols) == 0 || len(symbols) > maxSymbols {
		return nil, fmt.Errorf("symbols: list 1 to %d symbols separated by commas, for example /quotes?symbols=AAPL,EUR/USD", maxSymbols)
	}
	return symbols, nil
}
