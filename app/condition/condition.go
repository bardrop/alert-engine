// Package condition parses a rule's condition tree and evaluates it.
//
// It is pure: no I/O, no clock. Data comes in through Env, and the state
// that must survive between evaluations (and restarts) lives in State, which
// the caller stores.
package condition

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
)

// Kind says which path evaluates a rule.
type Kind string

const (
	// Stream rules run on every tick of their symbols.
	Stream Kind = "stream"
	// Daily rules run on closed daily candles. A rule is daily when it reads
	// a 1day indicator or a fundamentals field.
	Daily Kind = "daily"
	// News rules fire once per press release of their symbols: the whole
	// condition is {"news": {}}.
	News Kind = "news"
)

// Condition is a parsed, validated condition tree.
type Condition struct {
	Root        *Node           // nil for a news rule: it has no tree to evaluate
	Comparisons []*Comparison   // in tree order; Comparisons[i].Index == i
	Kind        Kind            // stream, daily or news
	Indicators  []IndicatorSpec // distinct indicators the tree reads
	Fields      []string        // distinct fundamentals paths the tree reads
}

// Node is one of: All (AND), Any (OR) or a single comparison.
type Node struct {
	All, Any []*Node
	Cmp      *Comparison
}

// Comparison is "left op right". Index is its slot in State.Prev.
type Comparison struct {
	Index       int
	Left, Right Operand
	Op          Operator
	OpName      string
}

// Parse decodes and validates a condition. Every error reads
// "condition.<path>: <problem>; <how to fix>".
func Parse(raw json.RawMessage) (*Condition, error) {
	p := &parser{uses: newUses()}
	root, err := p.node("condition", raw)
	if err != nil {
		return nil, err
	}
	if p.news {
		return &Condition{Kind: News}, nil
	}
	kind, err := p.uses.kind()
	if err != nil {
		return nil, err
	}
	return &Condition{
		Root:        root,
		Comparisons: p.cmps,
		Kind:        kind,
		Indicators:  p.uses.indicators,
		Fields:      p.uses.fields,
	}, nil
}

type parser struct {
	cmps []*Comparison
	uses *uses
	news bool // the condition is {"news": {}}
}

func (p *parser) node(path string, raw json.RawMessage) (*Node, error) {
	var obj map[string]json.RawMessage
	if isNull(raw) {
		return nil, invalid(path, "missing", `send {"all": [...]}, {"any": [...]} or {"left": ..., "op": ..., "right": ...}`)
	}
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, invalid(path, "must be an object", `send {"all": [...]}, {"any": [...]} or {"left": ..., "op": ..., "right": ...}`)
	}
	switch {
	case obj["news"] != nil:
		return nil, p.parseNews(path, obj)
	case obj["all"] != nil:
		children, err := p.list(path, "all", obj)
		return &Node{All: children}, err
	case obj["any"] != nil:
		children, err := p.list(path, "any", obj)
		return &Node{Any: children}, err
	default:
		cmp, err := p.comparison(path, obj)
		return &Node{Cmp: cmp}, err
	}
}

// parseNews accepts {"news": {}} as the whole condition. A press release is
// an event, not a state, so all/any cannot combine it with comparisons.
func (p *parser) parseNews(path string, obj map[string]json.RawMessage) error {
	if path != "condition" {
		return invalid(path+".news", "news must be the whole condition", `send "condition": {"news": {}} in a rule of its own`)
	}
	if err := onlyKeys(path, obj, "news"); err != nil {
		return err
	}
	var opts map[string]json.RawMessage
	if isNull(obj["news"]) || json.Unmarshal(obj["news"], &opts) != nil {
		return invalid(path+".news", "must be an object", `send {"news": {}}`)
	}
	if keys := slices.Sorted(maps.Keys(opts)); len(keys) > 0 {
		return invalid(path+".news", fmt.Sprintf("unknown key %q", keys[0]), `send {"news": {}}; it takes no options`)
	}
	p.news = true
	return nil
}

func (p *parser) list(path, key string, obj map[string]json.RawMessage) ([]*Node, error) {
	if err := onlyKeys(path, obj, key); err != nil {
		return nil, err
	}
	path += "." + key
	var items []json.RawMessage
	if err := json.Unmarshal(obj[key], &items); err != nil {
		return nil, invalid(path, "must be a list", "send a list of conditions")
	}
	if len(items) == 0 {
		return nil, invalid(path, "empty", "add at least one condition")
	}
	nodes := make([]*Node, len(items))
	for i, item := range items {
		n, err := p.node(path+"["+strconv.Itoa(i)+"]", item)
		if err != nil {
			return nil, err
		}
		nodes[i] = n
	}
	return nodes, nil
}

func (p *parser) comparison(path string, obj map[string]json.RawMessage) (*Comparison, error) {
	if err := onlyKeys(path, obj, "left", "op", "right"); err != nil {
		return nil, err
	}
	// Index is taken before the operands parse, so indexes follow tree order.
	cmp := &Comparison{Index: len(p.cmps)}
	p.cmps = append(p.cmps, cmp)

	var err error
	if cmp.Left, err = p.operand(path+".left", obj["left"]); err != nil {
		return nil, err
	}
	if cmp.OpName, cmp.Op, err = parseOperator(path+".op", obj["op"]); err != nil {
		return nil, err
	}
	if cmp.Right, err = p.operand(path+".right", obj["right"]); err != nil {
		return nil, err
	}
	return cmp, nil
}

func onlyKeys(path string, obj map[string]json.RawMessage, allowed ...string) error {
	keys := make([]string, 0, len(obj))
	for k := range obj {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		if !slices.Contains(allowed, k) {
			return invalid(path, fmt.Sprintf("unknown key %q", k),
				`a condition is {"all": [...]}, {"any": [...]} or {"left": ..., "op": ..., "right": ...}`)
		}
	}
	return nil
}

func invalid(path, problem, fix string) error {
	return fmt.Errorf("%s: %s; %s", path, problem, fix)
}

// isNull is true for an absent key (nil) or an explicit JSON null.
func isNull(raw json.RawMessage) bool {
	s := bytes.TrimSpace(raw)
	return len(s) == 0 || bytes.Equal(s, []byte("null"))
}
