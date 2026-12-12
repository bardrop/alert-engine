package engine

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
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

const (
	oneTick     = `{"symbol": "EVAL:A", "price": 1.0849, "timestamp": "2026-12-12T15:00:00.120Z"}`
	tickExample = `{"ticks": [` + oneTick + `]}`
)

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

// decodeTicks reads the body. A field the endpoint does not read is a 400,
// not dropped: a tick with "ts" for "timestamp" must not lose its time.
func decodeTicks(body io.Reader) ([]Tick, error) {
	raw, err := io.ReadAll(body)
	if err != nil {
		return nil, fmt.Errorf("could not read the body (%v); send at most 8 MB", err)
	}
	var req map[string]json.RawMessage
	if err := json.Unmarshal(raw, &req); err != nil {
		if _, ok := errors.AsType[*json.UnmarshalTypeError](err); ok {
			return nil, fmt.Errorf("body: must be an object; send %s", tickExample)
		}
		return nil, fmt.Errorf("body is not valid JSON (%v); send %s", err, tickExample)
	}
	if err := web.UniqueKeys(raw); err != nil {
		return nil, err
	}
	if k, ok := unknownField(req, "ticks"); ok {
		return nil, fmt.Errorf("body: unknown field %q; the body takes only ticks, for example %s", k, tickExample)
	}
	if isNull(req["ticks"]) {
		return nil, fmt.Errorf("ticks: missing; send %s", tickExample)
	}
	var items []json.RawMessage
	if err := json.Unmarshal(req["ticks"], &items); err != nil {
		return nil, fmt.Errorf("ticks: must be a list; send %s", tickExample)
	}
	ticks := make([]Tick, len(items))
	for i, item := range items {
		if ticks[i], err = decodeTick(fmt.Sprintf("ticks[%d]", i), item); err != nil {
			return nil, err
		}
	}
	return ticks, nil
}

// decodeTick reads one tick; at is its place in the body, such as ticks[3].
func decodeTick(at string, raw json.RawMessage) (Tick, error) {
	var t map[string]json.RawMessage
	if err := json.Unmarshal(raw, &t); err != nil || t == nil {
		return Tick{}, fmt.Errorf("%s: must be an object; for example %s", at, oneTick)
	}
	if k, ok := unknownField(t, "symbol", "price", "timestamp"); ok {
		return Tick{}, fmt.Errorf("%s: unknown field %q; a tick takes only symbol, price and timestamp", at, k)
	}
	var symbol string
	if !isNull(t["symbol"]) && json.Unmarshal(t["symbol"], &symbol) != nil {
		return Tick{}, fmt.Errorf(`%s.symbol: must be a string; for example "EVAL:A"`, at)
	}
	if symbol = strings.TrimSpace(symbol); symbol == "" {
		return Tick{}, fmt.Errorf(`%s.symbol: missing; for example "EVAL:A"`, at)
	}
	if isNull(t["price"]) {
		return Tick{}, fmt.Errorf("%s.price: missing; send a number, for example 1.0849", at)
	}
	var price float64
	if json.Unmarshal(t["price"], &price) != nil {
		return Tick{}, fmt.Errorf("%s.price: must be a number; for example 1.0849", at)
	}
	if !goodPrice(price) {
		return Tick{}, fmt.Errorf("%s.price: must be greater than 0; for example 1.0849", at)
	}
	ts, err := parseTimestamp(t["timestamp"])
	if err != nil {
		return Tick{}, fmt.Errorf("%s.timestamp: %v; use RFC 3339, for example 2026-12-12T15:00:00.120Z", at, err)
	}
	return Tick{Symbol: symbol, Price: price, Time: ts}, nil
}

// unknownField returns the first key of obj, by name, that is not allowed.
func unknownField(obj map[string]json.RawMessage, allowed ...string) (string, bool) {
	first, found := "", false
	for k := range obj {
		if !slices.Contains(allowed, k) && (!found || k < first) {
			first, found = k, true
		}
	}
	return first, found
}

// isNull is true for an absent field (nil) or an explicit JSON null.
func isNull(raw json.RawMessage) bool {
	raw = bytes.TrimSpace(raw)
	return len(raw) == 0 || string(raw) == "null"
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
