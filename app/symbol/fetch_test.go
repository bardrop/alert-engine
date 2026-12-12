package symbol

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// testKey must never show up in a URL or an error.
const testKey = "test-key-123"

// everyList is every reference list whose symbols /price or the stream take.
var everyList = []string{"/forex_pairs", "/cryptocurrencies", "/commodities", "/indices", "/bonds", "/etfs", "/stocks", "/funds"}

// fakeLists serves each list's body by path; a path without one gets 404.
type fakeLists struct {
	bodies map[string]string
	hang   string // a path that never answers

	mu       sync.Mutex
	paths    []string
	auths    []string
	queries  []string
	inFlight int
	most     int // the most requests in flight at once
}

func (f *fakeLists) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.paths = append(f.paths, r.URL.Path)
	f.auths = append(f.auths, r.Header.Get("Authorization"))
	f.queries = append(f.queries, r.URL.RawQuery)
	f.inFlight++
	f.most = max(f.most, f.inFlight)
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		f.inFlight--
		f.mu.Unlock()
	}()
	if r.URL.Path == f.hang {
		<-r.Context().Done()
		return
	}
	body, ok := f.bodies[r.URL.Path]
	if !ok {
		http.NotFound(w, r)
		return
	}
	_, _ = w.Write([]byte(body))
}

// allLists returns a body for every list, each with one symbol named after it.
func allLists() map[string]string {
	bodies := map[string]string{}
	for _, p := range everyList {
		bodies[p] = `{"data":[{"symbol":"` + strings.ToUpper(p[1:]) + `","name":"x"}],"status":"ok"}`
	}
	return bodies
}

func newFake(t *testing.T, f *fakeLists) *Fetcher {
	t.Helper()
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	return NewFetcher(srv.URL+"/", testKey) // a trailing slash is fine
}

func TestFetchReadsEveryListOneAtATime(t *testing.T) {
	fake := &fakeLists{bodies: allLists()}
	// /funds and /bonds wrap their rows in "result"; rows carry other fields.
	fake.bodies["/funds"] = `{"result":{"count":2,"list":[{"symbol":"VFIAX","name":"Vanguard 500","type":"Mutual Fund"},{"symbol":"FXAIX","country":"United States"}]},"status":"ok"}`
	fake.bodies["/stocks"] = `{"data":[{"symbol":"AAPL","exchange":"NASDAQ","access":{"plan":"Basic"}},{"symbol":"AAPL","exchange":"XETR"},{"symbol":""}],"status":"ok"}`
	f := newFake(t, fake)

	got, err := f.Fetch(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"FOREX_PAIRS", "COMMODITIES", "BONDS", "AAPL", "VFIAX", "FXAIX"} {
		if !slices.Contains(got, want) {
			t.Errorf("symbols %v miss %s", got, want)
		}
	}
	if slices.Contains(got, "") {
		t.Errorf("symbols %v hold a blank", got)
	}
	if !slices.Equal(fake.paths, everyList) {
		t.Errorf("asked for %v, want %v", fake.paths, everyList)
	}
	if fake.most != 1 {
		t.Errorf("%d requests at once, want one at a time", fake.most)
	}
	for i, auth := range fake.auths {
		if auth != "apikey "+testKey || strings.Contains(fake.queries[i], testKey) {
			t.Errorf("%s: Authorization %q, query %q; want the key in the header only", fake.paths[i], auth, fake.queries[i])
		}
	}
}

func TestFetchWithoutKeySendsNoAuthorization(t *testing.T) {
	fake := &fakeLists{bodies: allLists()}
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)
	if _, err := NewFetcher(srv.URL, "").Fetch(context.Background()); err != nil {
		t.Fatal(err)
	}
	if slices.ContainsFunc(fake.auths, func(a string) bool { return a != "" }) {
		t.Errorf("Authorization headers %q, want none: the lists are free", fake.auths)
	}
}

// Any bad list fails the whole fetch, so a partial list never replaces a
// whole one.
func TestFetchFailsOnAnyBadList(t *testing.T) {
	tests := []struct {
		name, body string
		want       string // the error, or its start where the JSON decoder words the rest
	}{
		{"API error", `{"code":401,"message":"**apikey** parameter is incorrect","status":"error"}`,
			"twelvedata /stocks: **apikey** parameter is incorrect"},
		{"no symbols", `{"data":[],"status":"ok"}`, "twelvedata /stocks: no symbols"},
		{"blank symbols only", `{"data":[{"symbol":""}],"status":"ok"}`, "twelvedata /stocks: no symbols"},
		{"no list at all", `{"status":"ok"}`, "twelvedata /stocks: no symbols"},
		{"data is not a list", `{"data":{"symbol":"AAPL"}}`, "twelvedata /stocks: want [, got {"},
		{"cut short", `{"data":[{"symbol":"AAPL"},{"sym`, "twelvedata /stocks: "},
		{"rows are not objects", `{"data":["AAPL"]}`, "twelvedata /stocks: "},
		{"not JSON", `<html>busy</html>`, "twelvedata /stocks: "},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := &fakeLists{bodies: allLists()}
			fake.bodies["/stocks"] = tt.body
			_, err := newFake(t, fake).Fetch(context.Background())
			if err == nil || !strings.HasPrefix(err.Error(), tt.want) {
				t.Fatalf("error = %v\nwant %s", err, tt.want)
			}
			if slices.Contains(fake.paths, "/funds") {
				t.Errorf("asked for /funds after /stocks failed")
			}
		})
	}

	fake := &fakeLists{bodies: allLists()}
	delete(fake.bodies, "/bonds")
	_, err := newFake(t, fake).Fetch(context.Background())
	if want := "twelvedata /bonds: 404 Not Found"; err == nil || err.Error() != want {
		t.Fatalf("missing list: error = %v, want %s", err, want)
	}
}

func TestFetchGivesEachListATimeout(t *testing.T) {
	fake := &fakeLists{bodies: allLists(), hang: "/etfs"}
	f := newFake(t, fake)
	f.timeout = 50 * time.Millisecond

	start := time.Now()
	_, err := f.Fetch(context.Background())
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "twelvedata /etfs: ") {
		t.Fatalf("error = %v, want /etfs to time out", err)
	}
	if strings.Contains(err.Error(), testKey) {
		t.Errorf("error shows the API key: %v", err)
	}
	if waited := time.Since(start); waited > 5*time.Second {
		t.Errorf("gave up after %v", waited)
	}
}

func TestFetchStopsWithItsContext(t *testing.T) {
	fake := &fakeLists{bodies: allLists(), hang: "/forex_pairs"}
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(20*time.Millisecond, cancel)
	if _, err := newFake(t, fake).Fetch(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
}
