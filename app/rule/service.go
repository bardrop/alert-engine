package rule

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/bardrop/alert-engine/app/condition"
	"github.com/bardrop/alert-engine/app/symbol"
)

const (
	maxSymbols   = 1000
	maxNameBytes = 200
)

// Service validates and stores rules, then tells the listeners.
type Service struct {
	repo       *Repository
	listeners  []Listener
	symbols    SymbolChecker // nil: symbols are not checked against a list
	skipPrefix string        // symbols with this prefix are not checked
}

// NewService returns a Service. Listeners are told about every change after
// it is stored.
func NewService(repo *Repository, listeners ...Listener) *Service {
	return &Service{repo: repo, listeners: listeners}
}

// SymbolChecker says whether Twelve Data knows a symbol; *symbol.Catalog is
// one.
type SymbolChecker interface {
	// Check returns nil for a known symbol, symbol.ErrNotLoaded while no list
	// is loaded, and otherwise an error that says how to fix the symbol.
	Check(sym string) error
}

// CheckSymbols makes Create refuse a symbol that check does not know, as a
// rule on it could never fire. Symbols that start with skipPrefix are not
// checked: the engine's EVAL: symbols get ticks only from POST /eval/ticks.
// Call it before serving.
func (s *Service) CheckSymbols(check SymbolChecker, skipPrefix string) {
	s.symbols, s.skipPrefix = check, skipPrefix
}

// UnavailableError means a rule can't be checked yet; the client should
// send it again after RetryAfter. It is a 503 with a Retry-After header.
type UnavailableError struct {
	Reason     string
	RetryAfter time.Duration
}

func (e *UnavailableError) Error() string { return e.Reason }

type createRequest struct {
	Name      string          `json:"name"`
	Symbols   []string        `json:"symbols"`
	Condition json.RawMessage `json:"condition"`
}

// Create validates body and stores the rule. A bad body gives *ValidationError.
func (s *Service) Create(ctx context.Context, userID string, body []byte) (Rule, error) {
	req, err := decode(body)
	if err != nil {
		return Rule{}, err
	}
	x, err := s.validate(req)
	if err != nil {
		return Rule{}, err
	}
	if err := s.checkSymbols(x.Symbols); err != nil {
		return Rule{}, err
	}
	x.ID = newID()
	x.UserID = userID
	x.CreatedAt = time.Now().UTC()
	if err := s.repo.insert(ctx, x); err != nil {
		return Rule{}, err
	}
	for _, l := range s.listeners {
		l.RuleAdded(x)
	}
	return x, nil
}

// example ends the error texts of a body that can't be read.
const example = `send {"name": "...", "symbols": ["EUR/USD"], "condition": {...}}`

// bodyKeys are the keys of a create body.
var bodyKeys = []string{"name", "symbols", "condition"}

// decode reads a create body: one JSON object with no fields beyond
// createRequest's, so a misspelt field is refused rather than ignored. A key
// in another case is refused too, as encoding/json would take "Name" for
// "name" without a word.
func decode(body []byte) (createRequest, error) {
	var keys map[string]json.RawMessage
	if json.Unmarshal(body, &keys) == nil { // not one object: the decoder below says why
		for _, k := range slices.Sorted(maps.Keys(keys)) {
			for _, want := range bodyKeys {
				if k != want && strings.EqualFold(k, want) {
					return createRequest{}, &ValidationError{fmt.Sprintf("unknown field %q; keys are lowercase: send %q", k, want)}
				}
			}
		}
	}
	var req createRequest
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		if errors.Is(err, io.EOF) {
			return req, &ValidationError{"body is empty; " + example}
		}
		if field, ok := strings.CutPrefix(err.Error(), "json: unknown field "); ok {
			return req, &ValidationError{fmt.Sprintf("unknown field %s; send only name, symbols and condition", field)}
		}
		return req, &ValidationError{fmt.Sprintf("body is not valid JSON (%v); %s", err, example)}
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return req, &ValidationError{"body has data after the JSON object; " + example}
	}
	return req, nil
}

func (s *Service) validate(req createRequest) (Rule, error) {
	bad := func(format string, args ...any) (Rule, error) {
		return Rule{}, &ValidationError{fmt.Sprintf(format, args...)}
	}
	name := strings.TrimSpace(req.Name)
	if name == "" || len(name) > maxNameBytes {
		return bad(`name: must be 1 to %d characters; for example "EUR/USD above 1.085"`, maxNameBytes)
	}
	if len(req.Symbols) == 0 || len(req.Symbols) > maxSymbols {
		return bad(`symbols: must list 1 to %d symbols; for example ["EUR/USD"]`, maxSymbols)
	}
	seen := make(map[string]bool, len(req.Symbols))
	symbols := make([]string, len(req.Symbols))
	for i, sym := range req.Symbols {
		sym = strings.TrimSpace(sym)
		switch {
		case sym == "" || strings.ContainsAny(sym, " \t\n,"):
			if err := s.exchangeHint(sym); err != nil {
				return bad(`symbols[%d]: %v`, i, err)
			}
			return bad(`symbols[%d]: %q is not a symbol; use a ticker such as "AAPL" or "EUR/USD"`, i, req.Symbols[i])
		case seen[sym]:
			return bad(`symbols[%d]: %q is listed twice; list each symbol once`, i, sym)
		}
		seen[sym] = true
		symbols[i] = sym
	}
	parsed, err := condition.Parse(req.Condition)
	if err != nil {
		return Rule{}, &ValidationError{err.Error()}
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, req.Condition); err != nil {
		return Rule{}, err
	}
	return Rule{
		Name:      name,
		Symbols:   symbols,
		Condition: compact.Bytes(),
		Parsed:    parsed,
		Kind:      parsed.Kind,
	}, nil
}

// checkSymbols refuses a symbol Twelve Data does not know. It runs after
// validate, so a request with a lasting problem gets its 400, not a 503.
// exchangeHint returns the symbol list's error for sym when only its exchange
// name has spaces, as in "DOGE/USD:Coinbase Pro": that error says which plain
// symbol to use. It returns nil when there is no better hint.
func (s *Service) exchangeHint(sym string) error {
	base, _, ok := strings.Cut(sym, ":")
	if !ok || base == "" || strings.ContainsAny(base, " \t\n,") || s.symbols == nil ||
		(s.skipPrefix != "" && strings.HasPrefix(sym, s.skipPrefix)) {
		return nil
	}
	if err := s.symbols.Check(sym); err != nil && !errors.Is(err, symbol.ErrNotLoaded) {
		return err
	}
	return nil
}

func (s *Service) checkSymbols(symbols []string) error {
	if s.symbols == nil {
		return nil
	}
	for i, sym := range symbols {
		if s.skipPrefix != "" && strings.HasPrefix(sym, s.skipPrefix) {
			continue
		}
		err := s.symbols.Check(sym)
		switch {
		case err == nil:
		case errors.Is(err, symbol.ErrNotLoaded):
			return &UnavailableError{
				Reason: fmt.Sprintf("symbols[%d]: %q can't be checked yet, as the list of Twelve Data symbols is still loading; retry in %d seconds",
					i, sym, int(symbol.RetryAfter/time.Second)),
				RetryAfter: symbol.RetryAfter,
			}
		default:
			return &ValidationError{fmt.Sprintf("symbols[%d]: %v", i, err)}
		}
	}
	return nil
}

// List returns a user's rules, oldest first.
func (s *Service) List(ctx context.Context, userID string) ([]Rule, error) {
	return s.repo.byUser(ctx, userID)
}

// Get returns one of a user's rules, or ErrNotFound.
func (s *Service) Get(ctx context.Context, userID, ruleID string) (Rule, error) {
	rules, err := s.repo.byUser(ctx, userID)
	if err != nil {
		return Rule{}, err
	}
	for _, x := range rules {
		if x.ID == ruleID {
			return x, nil
		}
	}
	return Rule{}, ErrNotFound
}

// Delete removes a user's rule, or returns ErrNotFound.
func (s *Service) Delete(ctx context.Context, userID, ruleID string) error {
	x, err := s.repo.delete(ctx, userID, ruleID)
	if err != nil {
		return err
	}
	for _, l := range s.listeners {
		l.RuleRemoved(x)
	}
	return nil
}

// All returns every rule of every user; the evaluators load it at boot.
func (s *Service) All(ctx context.Context) ([]Rule, error) {
	return s.repo.all(ctx)
}

func newID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b) // crypto/rand.Read never fails
	return "r_" + hex.EncodeToString(b)
}
