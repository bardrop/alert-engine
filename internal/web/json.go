package web

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

// UniqueKeys finds the first object in body that lists a key twice, and says
// where: `condition.all[1]: key "op" is listed twice; send each key once`.
// encoding/json keeps the last value without a word, and it fills a struct
// field from any case of its name, so keys that differ only in case count as
// the same key. Invalid JSON gives nil: the caller's decode explains it
// better.
func UniqueKeys(body []byte) error {
	if !json.Valid(body) { // also bounds the depth, and so the recursion
		return nil
	}
	w := keyWalker{dec: json.NewDecoder(bytes.NewReader(body))}
	w.dec.UseNumber() // a number too big for a float64 is not this check's business
	return w.value()
}

// keyWalker reads one JSON value token by token. steps is the path to it.
type keyWalker struct {
	dec   *json.Decoder
	steps []step
}

// step is a key in an object, or an index in a list (index >= 0).
type step struct {
	key   string
	index int
}

func (w *keyWalker) value() error {
	tok, err := w.dec.Token()
	if err != nil {
		return err
	}
	switch tok {
	case json.Delim('{'):
		seen := map[string]string{} // lower case: the key as sent
		for w.dec.More() {
			tok, err := w.dec.Token()
			if err != nil {
				return err
			}
			key := tok.(string)
			if first, ok := seen[strings.ToLower(key)]; ok {
				also := ""
				if first != key {
					also = fmt.Sprintf(" (also as %q)", first)
				}
				return fmt.Errorf("%s: key %q is listed twice%s; send each key once", w.path(), key, also)
			}
			seen[strings.ToLower(key)] = key
			if err := w.child(step{key: key, index: -1}); err != nil {
				return err
			}
		}
	case json.Delim('['):
		for i := 0; w.dec.More(); i++ {
			if err := w.child(step{index: i}); err != nil {
				return err
			}
		}
	default:
		return nil // a string, number, bool or null
	}
	_, err = w.dec.Token() // the closing } or ]
	return err
}

func (w *keyWalker) child(s step) error {
	w.steps = append(w.steps, s)
	err := w.value()
	w.steps = w.steps[:len(w.steps)-1]
	return err
}

// path renders the steps as condition.all[1]; the top level is "body".
func (w *keyWalker) path() string {
	var b strings.Builder
	for i, s := range w.steps {
		switch {
		case s.index >= 0:
			if i == 0 {
				b.WriteString("body")
			}
			b.WriteString("[" + strconv.Itoa(s.index) + "]")
		case i > 0:
			b.WriteString("." + s.key)
		default:
			b.WriteString(s.key)
		}
	}
	if b.Len() == 0 {
		return "body"
	}
	return b.String()
}
