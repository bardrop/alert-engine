package rule

import (
	"context"
	"testing"
)

func reading(id string, symbols ...string) Rule { return Rule{ID: id, Symbols: symbols} }

// No fetch starts for a symbol no rule reads.
func TestReadersSkipASymbolNoRuleReads(t *testing.T) {
	var rs Readers
	r := reading("r1", "AAPL")
	rs.Add(r)
	rs.Remove(r)
	if _, _, ok := rs.Fetch(context.Background(), "AAPL"); ok {
		t.Fatal("a fetch started for AAPL, which no rule reads any more")
	}
	if _, _, ok := rs.Fetch(context.Background(), "MSFT"); ok {
		t.Fatal("a fetch started for MSFT, which no rule ever read")
	}
}

// A fetch stops when the last rule on its symbol goes, not before.
func TestReadersStopAFetchWhenItsLastRuleGoes(t *testing.T) {
	var rs Readers
	r1, r2 := reading("r1", "AAPL"), reading("r2", "AAPL", "MSFT")
	rs.Add(r1)
	rs.Add(r2)
	ctx, done, ok := rs.Fetch(context.Background(), "AAPL")
	if !ok {
		t.Fatal("no fetch for AAPL, which two rules read")
	}
	defer done()
	rs.Remove(r1)
	if ctx.Err() != nil {
		t.Fatal("the fetch stopped while r2 still reads AAPL")
	}
	rs.Remove(r2)
	if ctx.Err() == nil {
		t.Fatal("the fetch goes on after the last rule on AAPL went")
	}
}

// done ends the fetch's context, so nothing is left behind.
func TestReadersDoneEndsTheFetch(t *testing.T) {
	var rs Readers
	r := reading("r1", "AAPL")
	rs.Add(r)
	ctx, done, _ := rs.Fetch(context.Background(), "AAPL")
	done()
	if ctx.Err() == nil {
		t.Fatal("the fetch's context lives on after done")
	}
	rs.Remove(r) // no fetch left to stop
}
