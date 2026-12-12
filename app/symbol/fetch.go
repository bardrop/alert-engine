package symbol

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// lists are the Twelve Data reference lists whose symbols GET /price or the
// price stream take. They cost no credits. Small ones go first, so a broken
// API fails fast; /funds is 85 MB.
var lists = []string{"/forex_pairs", "/cryptocurrencies", "/commodities", "/indices", "/bonds", "/etfs", "/stocks", "/funds"}

// Fetcher gets the reference lists from the Twelve Data REST API.
type Fetcher struct {
	baseURL string
	apiKey  string
	timeout time.Duration // for each list; /funds took 28 s when tried
	http    *http.Client
}

// NewFetcher returns a Fetcher for the API at baseURL ("" means
// https://api.twelvedata.com). apiKey may be "": the lists are free.
func NewFetcher(baseURL, apiKey string) *Fetcher {
	return &Fetcher{
		baseURL: strings.TrimSuffix(cmp.Or(baseURL, "https://api.twelvedata.com"), "/"),
		apiKey:  apiKey,
		timeout: 2 * time.Minute,
		http:    &http.Client{}, // no overall timeout: each list has its own
	}
}

// Fetch returns the symbols of every list (with repeats), asking for one
// list at a time. Any list that fails or holds no symbols fails it all, so a
// partial list never replaces a whole one.
func (f *Fetcher) Fetch(ctx context.Context) ([]string, error) {
	var all []string
	for _, path := range lists {
		n := len(all)
		var err error
		if all, err = f.list(ctx, path, all); err == nil && len(all) == n {
			err = errors.New("no symbols")
		}
		if err != nil {
			return nil, fmt.Errorf("twelvedata %s: %w", path, err)
		}
	}
	return all, nil
}

// list appends the symbols of one list to all.
func (f *Fetcher) list(ctx context.Context, path string, all []string) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, f.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, f.baseURL+path, nil)
	if err != nil {
		return all, err
	}
	if f.apiKey != "" {
		req.Header.Set("Authorization", "apikey "+f.apiKey) // in a header, so no URL or error holds it
	}
	resp, err := f.http.Do(req)
	if err != nil {
		return all, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return all, errors.New(resp.Status)
	}
	err = decode(resp.Body, func(symbol string) { all = append(all, symbol) })
	return all, err
}

// decode reads one list and calls add with each row's symbol. A list is
// {"data": [{"symbol": "AAPL", ...}, ...]}, or for /funds and /bonds
// {"result": {"count": 2, "list": [...]}}; an error is
// {"code": 401, "message": "...", "status": "error"}. It reads row by row, so
// a big list never sits in memory whole.
func decode(r io.Reader, add func(symbol string)) error {
	dec := json.NewDecoder(r)
	var status, message string
	err := members(dec, func(key string) error {
		switch key {
		case "data":
			return rows(dec, add)
		case "result":
			return members(dec, func(key string) error {
				if key == "list" {
					return rows(dec, add)
				}
				return skip(dec)
			})
		case "status":
			return dec.Decode(&status)
		case "message":
			return dec.Decode(&message)
		}
		return skip(dec)
	})
	if err == nil && status == "error" {
		err = errors.New(cmp.Or(message, `status "error"`))
	}
	return err
}

// members reads an object and calls value for each member, with dec at the
// member's value.
func members(dec *json.Decoder, value func(key string) error) error {
	if err := expect(dec, '{'); err != nil {
		return err
	}
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return err
		}
		key, _ := tok.(string) // a member's name is always a string
		if err := value(key); err != nil {
			return err
		}
	}
	return expect(dec, '}')
}

// row is one row of a list; its other fields are skipped.
type row struct {
	Symbol string `json:"symbol"`
}

// rows reads an array of rows and calls add with each non-blank symbol.
func rows(dec *json.Decoder, add func(symbol string)) error {
	if err := expect(dec, '['); err != nil {
		return err
	}
	for dec.More() {
		var r row
		if err := dec.Decode(&r); err != nil {
			return err
		}
		if r.Symbol != "" {
			add(r.Symbol)
		}
	}
	return expect(dec, ']')
}

// expect reads the next token and fails unless it is want.
func expect(dec *json.Decoder, want json.Delim) error {
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	if tok != want {
		return fmt.Errorf("want %v, got %v", want, tok)
	}
	return nil
}

// skip reads past one value.
func skip(dec *json.Decoder) error {
	var v json.RawMessage
	return dec.Decode(&v)
}
