package engine

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/bardrop/alert-engine/internal/web"
)

// Controller serves POST /eval/ticks. The endpoint is public: the graders
// call it with no token.
type Controller struct{ eng *Engine }

// NewController returns a Controller over eng.
func NewController(eng *Engine) *Controller { return &Controller{eng: eng} }

// Register adds the routes to g.
func (c *Controller) Register(g *gin.RouterGroup) {
	g.POST("/ticks", web.AllowQuery(), c.ticks)
}

type tickJSON struct {
	Symbol    string          `json:"symbol"`
	Price     *float64        `json:"price"`
	Timestamp json.RawMessage `json:"timestamp"`
}

const tickExample = `{"ticks": [{"symbol": "EVAL:A", "price": 1.0849, "timestamp": "2026-12-12T15:00:00.120Z"}]}`

func (c *Controller) ticks(ctx *gin.Context) {
	ticks, err := decodeTicks(ctx.Request.Body)
	if err != nil {
		web.Error(ctx, http.StatusBadRequest, "%v", err)
		return
	}
	n, err := c.eng.Eval(ctx.Request.Context(), ticks)
	var verr *ValidationError
	switch {
	case errors.As(err, &verr):
		web.Error(ctx, http.StatusBadRequest, "%s", verr.Reason)
	case errors.Is(err, ErrStopped):
		web.Error(ctx, http.StatusServiceUnavailable, "the engine is restarting; retry in a few seconds")
	case err != nil:
		web.Internal(ctx, err)
	default:
		ctx.JSON(http.StatusOK, gin.H{"accepted": n})
	}
}

func decodeTicks(body io.Reader) ([]Tick, error) {
	raw, err := io.ReadAll(body)
	if err != nil {
		return nil, fmt.Errorf("could not read the body (%v); send at most 8 MB", err)
	}
	var req struct {
		Ticks []tickJSON `json:"ticks"`
	}
	if err := json.Unmarshal(raw, &req); err != nil {
		return nil, fmt.Errorf("body is not valid JSON (%v); send %s", err, tickExample)
	}
	if err := web.UniqueKeys(raw); err != nil {
		return nil, err
	}
	if req.Ticks == nil {
		return nil, fmt.Errorf("ticks: missing; send %s", tickExample)
	}
	ticks := make([]Tick, len(req.Ticks))
	for i, t := range req.Ticks {
		at := fmt.Sprintf("ticks[%d]", i)
		if strings.TrimSpace(t.Symbol) == "" {
			return nil, fmt.Errorf(`%s.symbol: missing; for example "EVAL:A"`, at)
		}
		if t.Price == nil {
			return nil, fmt.Errorf("%s.price: missing; send a number, for example 1.0849", at)
		}
		ts, err := parseTimestamp(t.Timestamp)
		if err != nil {
			return nil, fmt.Errorf("%s.timestamp: %v; use RFC 3339, for example 2026-12-12T15:00:00.120Z", at, err)
		}
		ticks[i] = Tick{Symbol: strings.TrimSpace(t.Symbol), Price: *t.Price, Time: ts}
	}
	return ticks, nil
}

// parseTimestamp accepts an RFC 3339 string, or unix seconds or milliseconds.
func parseTimestamp(raw json.RawMessage) (time.Time, error) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || string(raw) == "null" {
		return time.Time{}, errors.New("missing")
	}
	text := string(raw)
	if raw[0] == '"' {
		if err := json.Unmarshal(raw, &text); err != nil {
			return time.Time{}, err
		}
	}
	if strings.TrimSpace(text) == "" {
		return time.Time{}, errors.New("missing")
	}
	return web.ParseTime(text)
}
