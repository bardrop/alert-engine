package symbol

import (
	"encoding/json"
	"log/slog"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/bardrop/alert-engine/internal/web"
)

// Search finds symbols by how they start, case ignored: the shortest first,
// so the symbol typed so far leads, then its pair in US dollars, and each
// keeps its own spelling.
func TestListSearch(t *testing.T) {
	l := NewList([]string{"ETH/USD", "ETH/BTC", "ETHE", "ETH", "eth", "BETH", "ETHUSDT", "AAPL"})
	for _, tt := range []struct {
		q     string
		limit int
		want  []string
	}{
		{"eth", 10, []string{"ETH", "eth", "ETH/USD", "ETHE", "ETH/BTC", "ETHUSDT"}},
		{"Eth/", 10, []string{"ETH/USD", "ETH/BTC"}},
		{"eth", 3, []string{"ETH", "eth", "ETH/USD"}},
		{"ethusdt", 10, []string{"ETHUSDT"}},
		{"zzz", 10, []string{}},
	} {
		if got := l.Search(tt.q, tt.limit); !slices.Equal(got, tt.want) {
			t.Errorf("Search(%q, %d) = %q, want %q", tt.q, tt.limit, got, tt.want)
		}
	}
}

// A symbol a rule can't hold (a space or a comma: the feed and /quotes take
// comma lists) is never offered.
func TestListSearchOffersOnlySymbolsARuleTakes(t *testing.T) {
	l := NewList([]string{"CYBR", "CYBR B", "CYBR,X", "CYBR\tT"})
	if got := l.Search("cybr", 10); !slices.Equal(got, []string{"CYBR"}) {
		t.Fatalf("Search = %q, want only CYBR", got)
	}
}

// The shortest are found wherever they sit among many longer matches.
func TestListSearchKeepsTheShortest(t *testing.T) {
	var symbols []string
	for i := range 2000 {
		symbols = append(symbols, "AB"+strings.Repeat("X", 1+i%7)+string(rune('A'+i%26)))
	}
	symbols = append(symbols, "ABZ", "AB")
	got := NewList(symbols).Search("ab", 2)
	if !slices.Equal(got, []string{"AB", "ABZ"}) {
		t.Fatalf("Search = %q, want AB then ABZ", got)
	}
}

func symbolsAPI(t *testing.T, c *Catalog) func(path string) *httptest.ResponseRecorder {
	t.Helper()
	r := web.NewRouter(slog.New(slog.DiscardHandler))
	NewController(c).Register(&r.RouterGroup)
	return func(path string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		return w
	}
}

func TestSymbolsEndpoint(t *testing.T) {
	c := &Catalog{}
	c.list.Store(NewList([]string{"ETH/USD", "ETH/BTC", "AAPL"}))
	get := symbolsAPI(t, c)

	w := get("/symbols?q=eth")
	var out struct{ Symbols []string }
	_ = json.Unmarshal(w.Body.Bytes(), &out)
	if w.Code != 200 || !slices.Equal(out.Symbols, []string{"ETH/USD", "ETH/BTC"}) {
		t.Fatalf("?q=eth = %d %s, want 200 with ETH/USD and ETH/BTC", w.Code, w.Body)
	}
	if cc := w.Header().Get("Cache-Control"); !strings.Contains(cc, "max-age=300") {
		t.Errorf("Cache-Control = %q, want max-age=300: the list changes once a day", cc)
	}
	if w := get("/symbols?q=eth&limit=1"); !strings.Contains(w.Body.String(), `["ETH/USD"]`) {
		t.Errorf("limit=1 = %s, want only ETH/USD", w.Body)
	}
	if w := get("/symbols?q=zzz"); w.Code != 200 || !strings.Contains(w.Body.String(), `"symbols":[]`) {
		t.Errorf("no match = %d %s, want 200 and an empty list", w.Code, w.Body)
	}
	for _, tt := range []struct{ query, err string }{
		{"", `q: send the start of a symbol, for example ?q=eth`},
		{"q=", `q: send the start of a symbol, for example ?q=eth`},
		{"q=" + strings.Repeat("a", 65), `q: at most 64 characters, got 65`},
		{"q=eth&limit=0", `limit: "0" is not a number from 1 to 50; omit it for 10`},
		{"q=eth&limit=51", `limit: "51" is not a number from 1 to 50; omit it for 10`},
		{"q=eth&limit=x", `limit: "x" is not a number from 1 to 50; omit it for 10`},
		{"q=eth&sort=len", `unknown query parameter "sort"; this endpoint takes q, limit`},
	} {
		w := get("/symbols?" + tt.query)
		var e struct{ Error string }
		_ = json.Unmarshal(w.Body.Bytes(), &e)
		if w.Code != 400 || e.Error != tt.err {
			t.Errorf("?%s = %d %q, want 400 %q", tt.query, w.Code, e.Error, tt.err)
		}
	}
}

// Before the first list loads, a search is a 503 that says when to retry.
func TestSymbolsEndpointBeforeTheListLoads(t *testing.T) {
	w := symbolsAPI(t, &Catalog{})("/symbols?q=eth")
	if w.Code != 503 || w.Header().Get("Retry-After") != "30" || !strings.Contains(w.Body.String(), "not loaded yet") {
		t.Fatalf("= %d %v %s, want 503, Retry-After 30 and why", w.Code, w.Header(), w.Body)
	}
}

// The pair in US dollars is the one most traders mean: "BTC" gives BTC, then
// BTC/USD, then the rest as before (shortest first, then A to Z), so BTC/UGX
// no longer comes first.
func TestListSearchPutsTheUSDPairRightAfterTheExactMatch(t *testing.T) {
	l := NewList([]string{"BTC/UGX", "BTC/USD", "BTC/EUR", "BTC/USDT", "BTCS", "BTC", "EUR/GBP", "EUR/USD"})
	for _, tt := range []struct {
		q     string
		limit int
		want  []string
	}{
		{"btc", 10, []string{"BTC", "BTC/USD", "BTCS", "BTC/EUR", "BTC/UGX", "BTC/USDT"}},
		{"btc", 2, []string{"BTC", "BTC/USD"}},
		{"BTC/U", 10, []string{"BTC/USD", "BTC/UGX", "BTC/USDT"}},
		{"btc/e", 10, []string{"BTC/EUR"}},
		{"eur", 10, []string{"EUR/USD", "EUR/GBP"}},
		{"btc/usd", 10, []string{"BTC/USD", "BTC/USDT"}},
	} {
		if got := l.Search(tt.q, tt.limit); !slices.Equal(got, tt.want) {
			t.Errorf("Search(%q, %d) = %q, want %q", tt.q, tt.limit, got, tt.want)
		}
	}
}
