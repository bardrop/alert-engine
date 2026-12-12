package quote

import (
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/bardrop/alert-engine/internal/web"
)

func TestQuotesEndpoint(t *testing.T) {
	at := time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)
	r := web.NewRouter(slog.New(slog.DiscardHandler))
	NewController(NewService(fakeLive{"EVAL:A": {Price: 1.5, AsOf: at}}, &fakeSource{}, discard)).Register(&r.RouterGroup)
	get := func(query string) (int, string) {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/quotes?"+query, nil))
		return w.Code, w.Body.String()
	}

	tests := []struct {
		name, query string
		code        int
		body        string // the whole body, or a part of an error
	}{
		{"known and unknown", "symbols=EVAL:A,NOPE", 200, `{"quotes":[{"symbol":"EVAL:A","price":1.5,"as_of":"2026-12-12T15:00:00.000Z"}],` +
			`"missing":[{"symbol":"NOPE","reason":"refused by Twelve Data: **symbol** not found"}]}`},
		{"repeats and blanks", "symbols=EVAL:A,,%20EVAL:A%20,", 200, `{"quotes":[{"symbol":"EVAL:A","price":1.5,"as_of":"2026-12-12T15:00:00.000Z"}],"missing":[]}`},
		{"none known", "symbols=EVAL:B", 200, `{"quotes":[],"missing":[{"symbol":"EVAL:B","reason":"no tick yet; EVAL: symbols get prices only from POST /eval/ticks"}]}`},
		{"missing", "", 400, "list 1 to 20 symbols"},
		{"too many", "symbols=" + manySymbols(21), 400, "list 1 to 20 symbols"},
		{"space inside", "symbols=AA%20PL", 400, `AA PL\" is not a symbol`},
		{"too long", "symbols=" + strings.Repeat("X", 33), 400, "is not a symbol"},
		{"unknown parameter", "symbol=AAPL", 400, `unknown query parameter \"symbol\"; this endpoint takes symbols`},
		{"repeated parameter", "symbols=AAPL&symbols=MSFT", 400, `query parameter \"symbols\" is repeated; send it once`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			code, body := get(tt.query)
			if code != tt.code || (code == 200 && body != tt.body) || (code != 200 && !strings.Contains(body, tt.body)) {
				t.Errorf("GET /quotes?%s = %d %s\nwant %d %s", tt.query, code, body, tt.code, tt.body)
			}
		})
	}
}

// manySymbols returns "S1,S2,...,Sn".
func manySymbols(n int) string {
	syms := make([]string, n)
	for i := range syms {
		syms[i] = fmt.Sprintf("S%d", i+1)
	}
	return strings.Join(syms, ",")
}
