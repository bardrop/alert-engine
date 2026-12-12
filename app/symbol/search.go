package symbol

import (
	"slices"
	"strings"
)

// Search returns up to limit symbols that start with q, case ignored: the
// shortest first, so the symbol typed so far leads, then in list order. Right
// after the symbols q names exactly comes its pair in US dollars ("BTC" gives
// BTC, then BTC/USD), the one most traders mean. Each keeps its own spelling.
// It reads every match once and holds only limit of them, so a one-letter q
// over 415,000 symbols stays cheap.
func (l *List) Search(q string, limit int) []string {
	key := strings.ToLower(q)
	pair := usdPair(key)
	var pairs []entry // the pair in US dollars, in each spelling the list has
	if pair != "" {
		j, _ := slices.BinarySearchFunc(l.entries, pair, func(e entry, key string) int { return strings.Compare(e.lower, key) })
		for ; j < len(l.entries) && l.entries[j].lower == pair; j++ {
			pairs = append(pairs, l.entries[j])
		}
	}
	i, _ := slices.BinarySearchFunc(l.entries, key, func(e entry, key string) int { return strings.Compare(e.lower, key) })
	best := make([]entry, 0, limit) // the shortest so far, shortest first
	for ; i < len(l.entries) && strings.HasPrefix(l.entries[i].lower, key); i++ {
		e := l.entries[i]
		if e.lower == pair {
			continue // goes right after the exact matches
		}
		if len(best) == limit && len(e.lower) >= len(best[limit-1].lower) {
			continue
		}
		if len(best) == limit {
			best = best[:limit-1]
		}
		at, _ := slices.BinarySearchFunc(best, len(e.lower), func(b entry, n int) int {
			if len(b.lower) <= n {
				return -1 // after the ones as short, which came first in the list
			}
			return 1
		})
		best = slices.Insert(best, at, e)
	}
	exact := 0 // the exact matches are the shortest: they lead
	for exact < len(best) && best[exact].lower == key {
		exact++
	}
	out := make([]string, 0, len(best)+len(pairs))
	for _, part := range [][]entry{best[:exact], pairs, best[exact:]} {
		for _, e := range part {
			out = append(out, e.exact)
		}
	}
	return out[:min(len(out), limit)]
}

// usdPair is the lower-case symbol of the pair in US dollars that key starts,
// or "": "btc", "btc/" and "btc/us" give "btc/usd"; "btc/e" and "btc/usd"
// give "" (the second is an exact match already).
func usdPair(key string) string {
	base, _, _ := strings.Cut(key, "/")
	pair := base + "/usd"
	if base == "" || pair == key || !strings.HasPrefix(pair, key) {
		return ""
	}
	return pair
}

// Search is List.Search on the loaded list, or ErrNotLoaded.
func (c *Catalog) Search(q string, limit int) ([]string, error) {
	l := c.list.Load()
	if l == nil {
		return nil, ErrNotLoaded
	}
	return l.Search(q, limit), nil
}
