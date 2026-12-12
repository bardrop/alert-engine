package rule

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/bardrop/alert-engine/app/condition"
	"github.com/bardrop/alert-engine/internal/web"
)

// Controller serves the rules API.
type Controller struct{ svc *Service }

// NewController returns a Controller over svc.
func NewController(svc *Service) *Controller { return &Controller{svc: svc} }

// Register adds the routes to g.
func (c *Controller) Register(g *gin.RouterGroup) {
	g.POST("/users/:user_id/rules", web.AllowQuery(), c.create)
	g.GET("/users/:user_id/rules", web.AllowQuery(), c.list)
	g.DELETE("/users/:user_id/rules/:rule_id", web.AllowQuery(), c.delete)
}

type ruleJSON struct {
	RuleID    string          `json:"rule_id"`
	Name      string          `json:"name"`
	Symbols   []string        `json:"symbols"`
	Condition json.RawMessage `json:"condition"`
	Kind      condition.Kind  `json:"kind"`
	CreatedAt string          `json:"created_at"`
	Problems  []Problem       `json:"problems"` // what keeps the rule from working; [] when nothing does
}

func (c *Controller) toJSON(x Rule) ruleJSON {
	problems := c.svc.Problems(x)
	if problems == nil {
		problems = []Problem{}
	}
	return ruleJSON{
		RuleID:    x.ID,
		Name:      x.Name,
		Symbols:   x.Symbols,
		Condition: x.Condition,
		Kind:      x.Kind,
		CreatedAt: web.FormatTime(x.CreatedAt),
		Problems:  problems,
	}
}

func (c *Controller) create(ctx *gin.Context) {
	body, err := io.ReadAll(ctx.Request.Body)
	if err != nil {
		web.Error(ctx, http.StatusRequestEntityTooLarge, "could not read the body: %v; send a smaller request", err)
		return
	}
	if err := web.UniqueKeys(body); err != nil {
		web.Error(ctx, http.StatusBadRequest, "%v", err)
		return
	}
	x, err := c.svc.Create(ctx.Request.Context(), ctx.Param("user_id"), body)
	if err != nil {
		writeErr(ctx, err)
		return
	}
	ctx.JSON(http.StatusCreated, c.toJSON(x))
}

func (c *Controller) list(ctx *gin.Context) {
	rules, err := c.svc.List(ctx.Request.Context(), ctx.Param("user_id"))
	if err != nil {
		writeErr(ctx, err)
		return
	}
	out := make([]ruleJSON, len(rules))
	for i, x := range rules {
		out[i] = c.toJSON(x)
	}
	ctx.JSON(http.StatusOK, gin.H{"rules": out})
}

func (c *Controller) delete(ctx *gin.Context) {
	if err := c.svc.Delete(ctx.Request.Context(), ctx.Param("user_id"), ctx.Param("rule_id")); err != nil {
		writeErr(ctx, err)
		return
	}
	ctx.Status(http.StatusNoContent)
}

func writeErr(ctx *gin.Context, err error) {
	var verr *ValidationError
	var uerr *UnavailableError
	switch {
	case errors.As(err, &verr):
		web.Error(ctx, http.StatusBadRequest, "%s", verr.Reason)
	case errors.As(err, &uerr):
		ctx.Header("Retry-After", strconv.Itoa(int(uerr.RetryAfter/time.Second)))
		web.Error(ctx, http.StatusServiceUnavailable, "%s", uerr.Reason)
	case errors.Is(err, ErrNotFound):
		web.Error(ctx, http.StatusNotFound, "rule %q not found for user %q; list the rules with GET /users/%s/rules",
			ctx.Param("rule_id"), ctx.Param("user_id"), ctx.Param("user_id"))
	default:
		web.Internal(ctx, err)
	}
}
