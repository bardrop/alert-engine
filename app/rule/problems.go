package rule

import (
	"maps"
	"sync"
)

// Problem is something that keeps a rule from working on one of its symbols,
// found after the rule was accepted: the price feed refused the symbol, its
// history could not be fetched, the API refused an indicator. GET /rules
// shows each one, so a rule never fails without a word.
type Problem struct {
	Symbol string `json:"symbol"`
	Reason string `json:"reason"` // what is wrong, and what it means for the rule
}

// Diagnoser is a Listener that can tell what keeps a rule from working.
type Diagnoser interface {
	Problems(r Rule) []Problem
}

// Problems returns what keeps r from working, as its evaluators tell it.
func (s *Service) Problems(r Rule) []Problem {
	var out []Problem
	for _, l := range s.listeners {
		if d, ok := l.(Diagnoser); ok {
			out = append(out, d.Problems(r)...)
		}
	}
	return out
}

// ProblemSet holds a Diagnoser's problems by symbol and topic, such as
// "feed" or "history 1min". It is safe for concurrent use; the zero value is
// empty and ready.
type ProblemSet struct {
	mu sync.Mutex
	by map[string]map[string]string // symbol → topic → reason
}

// Set records the problem of symbol on topic.
func (p *ProblemSet) Set(symbol, topic, reason string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.by == nil {
		p.by = map[string]map[string]string{}
	}
	if p.by[symbol] == nil {
		p.by[symbol] = map[string]string{}
	}
	p.by[symbol][topic] = reason
}

// Clear removes the problem of symbol on topic.
func (p *ProblemSet) Clear(symbol, topic string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.by[symbol], topic)
	if len(p.by[symbol]) == 0 {
		delete(p.by, symbol)
	}
}

// Replace sets all the problems of symbol at once: by topic, none if empty.
func (p *ProblemSet) Replace(symbol string, byTopic map[string]string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(byTopic) == 0 {
		delete(p.by, symbol)
		return
	}
	if p.by == nil {
		p.by = map[string]map[string]string{}
	}
	p.by[symbol] = maps.Clone(byTopic)
}

// For returns the problems of symbols on topics, in that order.
func (p *ProblemSet) For(symbols, topics []string) []Problem {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []Problem
	for _, symbol := range symbols {
		for _, t := range topics {
			if reason, ok := p.by[symbol][t]; ok {
				out = append(out, Problem{Symbol: symbol, Reason: reason})
			}
		}
	}
	return out
}
