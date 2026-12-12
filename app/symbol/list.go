// Package symbol knows which symbols Twelve Data can price or stream, so a
// rule on a symbol that could never fire is refused when it is created.
package symbol

import (
	"cmp"
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// hint ends the reason for an unknown symbol.
const hint = `check the spelling (forex and crypto use a slash, e.g. "AUD/USD")`

// List is a set of symbols with a lowercase index in one slice: entries
// sorted by lowercase form, so the spellings that differ only in case sit
// side by side and one binary search finds them all. For Twelve Data's
// 415,000 symbols it takes 17 MB and builds in 60 ms; a set plus a lowercase
// map took 50 MB. It never changes after NewList.
type List struct {
	entries []entry
}

type entry struct {
	lower string // strings.ToLower(exact)
	exact string
}

// NewList returns a List of symbols. Blanks, repeats and symbols with a line
// break (which the disk copy can't hold), a space, a tab or a comma (which a
// rule can't hold: the feed and /quotes take comma lists) are dropped. About
// 65 of Twelve Data's symbols hold a space, such as "CYBR B".
func NewList(symbols []string) *List {
	entries := make([]entry, 0, len(symbols))
	for _, s := range symbols {
		if s != "" && !strings.ContainsAny(s, "\r\n \t,") {
			entries = append(entries, entry{lower: strings.ToLower(s), exact: s})
		}
	}
	slices.SortFunc(entries, func(a, b entry) int {
		return cmp.Or(strings.Compare(a.lower, b.lower), strings.Compare(a.exact, b.exact))
	})
	return &List{entries: slices.Clone(slices.Compact(entries))} // the clone frees the repeats' room
}

// Len returns the number of symbols.
func (l *List) Len() int { return len(l.entries) }

// Check returns nil if sym is on the list. Otherwise its error says how to
// fix sym, for example `"eth/usd" is not a symbol; use "ETH/USD"`.
func (l *List) Check(sym string) error {
	if base, _, ok := strings.Cut(sym, ":"); ok && base != "" {
		if fix := l.fix(base); len(fix) > 0 {
			return fmt.Errorf("%q has an exchange suffix, which is not supported; use the plain symbol %s", sym, or(fix))
		}
		return fmt.Errorf("%q has an exchange suffix, which is not supported, and %q is an unknown symbol; %s", sym, base, hint)
	}
	fix := l.fix(sym)
	switch {
	case len(fix) == 1 && fix[0] == sym:
		return nil
	case len(fix) > 0:
		return fmt.Errorf("%q is not a symbol; use %s", sym, or(fix))
	}
	return fmt.Errorf("%q is an unknown symbol; %s", sym, hint)
}

// fix returns the symbols to use for sym: sym itself if it is on the list,
// else every symbol that differs from it only in case (maybe none).
func (l *List) fix(sym string) []string {
	key := strings.ToLower(sym)
	i, _ := slices.BinarySearchFunc(l.entries, key, func(e entry, key string) int { return strings.Compare(e.lower, key) })
	var same []string
	for ; i < len(l.entries) && l.entries[i].lower == key; i++ {
		if l.entries[i].exact == sym {
			return []string{sym}
		}
		same = append(same, l.entries[i].exact)
	}
	return same
}

// or quotes symbols as a choice: "A", "B" or "C".
func or(symbols []string) string {
	quoted := make([]string, len(symbols))
	for i, s := range symbols {
		quoted[i] = strconv.Quote(s)
	}
	if len(quoted) == 1 {
		return quoted[0]
	}
	return strings.Join(quoted[:len(quoted)-1], ", ") + " or " + quoted[len(quoted)-1]
}
