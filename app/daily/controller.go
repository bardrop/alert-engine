package daily

import (
	"errors"
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"

	"github.com/bardrop/alert-engine/app/market"
	"github.com/bardrop/alert-engine/app/rule"
	"github.com/bardrop/alert-engine/internal/web"
)

const (
	defaultDays = 30
	maxDays     = 1000
)

// Controller serves the backtest.
type Controller struct {
	rules *rule.Service
	svc   *Service
}

// NewController returns a Controller.
func NewController(rules *rule.Service, svc *Service) *Controller {
	return &Controller{rules: rules, svc: svc}
}

// Register adds the routes to g.
func (c *Controller) Register(g *gin.RouterGroup) {
	g.GET("/users/:user_id/rules/:rule_id/backtest", web.AllowQuery("days"), c.backtest)
}

type hitJSON struct {
	Symbol      string             `json:"symbol"`
	TriggeredAt string             `json:"triggered_at"` // the candle's date
	Values      map[string]float64 `json:"values"`
}

func (c *Controller) backtest(ctx *gin.Context) {
	days := defaultDays
	if s := ctx.Query("days"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 || n > maxDays {
			web.Error(ctx, http.StatusBadRequest, "days: %q is not a number from 1 to %d; omit it for %d", s, maxDays, defaultDays)
			return
		}
		days = n
	}
	r, err := c.rules.Get(ctx.Request.Context(), ctx.Param("user_id"), ctx.Param("rule_id"))
	if errors.Is(err, rule.ErrNotFound) {
		web.Error(ctx, http.StatusNotFound, "rule %q not found for user %q; list the rules with GET /users/%s/rules",
			ctx.Param("rule_id"), ctx.Param("user_id"), ctx.Param("user_id"))
		return
	}
	if err != nil {
		web.Internal(ctx, err)
		return
	}
	hits, problems, err := c.svc.Backtest(ctx.Request.Context(), r, days)
	var verr *ValidationError
	switch {
	case errors.As(err, &verr):
		web.Error(ctx, http.StatusBadRequest, "%s", verr.Reason)
		return
	case market.Rejected(err):
		web.Error(ctx, http.StatusBadRequest, "market data: %v; check the rule's symbols and indicator parameters", err)
		return
	case err != nil:
		_ = ctx.Error(err)
		web.Error(ctx, http.StatusBadGateway, "market data unavailable: %v; retry in a minute", err)
		return
	}
	out := make([]hitJSON, len(hits))
	for i, h := range hits {
		out[i] = hitJSON{Symbol: h.Symbol, TriggeredAt: h.Date, Values: h.Values}
	}
	if problems == nil {
		problems = []rule.Problem{} // [] rather than null: the list is always there
	}
	ctx.JSON(http.StatusOK, gin.H{"alerts": out, "problems": problems})
}
