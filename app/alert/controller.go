package alert

import (
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"

	"github.com/bardrop/alert-engine/internal/web"
)

const (
	defaultLimit = 10_000
	maxLimit     = 100_000
)

// Controller serves GET /users/{user_id}/alerts.
type Controller struct{ repo *Repository }

// NewController returns a Controller over repo.
func NewController(repo *Repository) *Controller { return &Controller{repo: repo} }

// Register adds the routes to g.
func (c *Controller) Register(g *gin.RouterGroup) {
	g.GET("/users/:user_id/alerts", web.AllowQuery("since", "limit"), c.list)
}

type alertJSON struct {
	AlertID     string         `json:"alert_id"`
	RuleID      string         `json:"rule_id"`
	Symbol      string         `json:"symbol"`
	TriggeredAt string         `json:"triggered_at"`
	DetectedAt  string         `json:"detected_at"`
	Values      map[string]any `json:"values"`
}

func (c *Controller) list(ctx *gin.Context) {
	since, err := web.ParseTime(ctx.Query("since"))
	if err != nil {
		web.Error(ctx, http.StatusBadRequest, "since: %v; use RFC 3339, for example 2026-12-12T15:00:00Z", err)
		return
	}
	limit := defaultLimit
	if s := ctx.Query("limit"); s != "" {
		if limit, err = strconv.Atoi(s); err != nil || limit < 1 || limit > maxLimit {
			web.Error(ctx, http.StatusBadRequest, "limit: %q is not a number from 1 to %d; omit it for %d", s, maxLimit, defaultLimit)
			return
		}
	}
	alerts, err := c.repo.Since(ctx.Request.Context(), ctx.Param("user_id"), since, limit)
	if err != nil {
		web.Internal(ctx, err)
		return
	}
	out := make([]alertJSON, len(alerts))
	for i, a := range alerts {
		out[i] = alertJSON{
			AlertID:     a.ID,
			RuleID:      a.RuleID,
			Symbol:      a.Symbol,
			TriggeredAt: web.FormatTime(a.TriggeredAt),
			DetectedAt:  web.FormatTime(a.DetectedAt),
			Values:      a.Values,
		}
	}
	ctx.JSON(http.StatusOK, gin.H{"alerts": out})
}
