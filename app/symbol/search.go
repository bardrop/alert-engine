package symbol

import (
	"slices"
	"strings"
)

// Search returns up to limit symbols that start with q, case ignored: the
// shortest first, so the symbol typed so far leads, then in list order. Each
// keeps its own spelling. It reads every match once and holds only limit of
// them, so a one-letter q over 415,000 symbols stays cheap.
func (l *List) Search(q string, limit int) []string {
	key := strings.ToLower(q)
	i, _ := slices.BinarySearchFunc(l.entries, key, func(e entry, key string) int { return strings.Compare(e.lower, key) })
	best := make([]entry, 0, limit) // the shortest so far, shortest first
	for ; i < len(l.entries) && strings.HasPrefix(l.entries[i].lower, key); i++ {
		e := l.entries[i]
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
	out := make([]string, len(best))
	for i, e := range best {
		out[i] = e.exact
	}
	return out
}

// Search is List.Search on the loaded list, or ErrNotLoaded.
func (c *Catalog) Search(q string, limit int) ([]string, error) {
	l := c.list.Load()
	if l == nil {
		return nil, ErrNotLoaded
	}
	return l.Search(q, limit), nil
}
