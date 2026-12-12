package symbol

import "testing"

const wantHint = `check the spelling (forex and crypto use a slash, e.g. "AUD/USD")`

func TestListCheck(t *testing.T) {
	// Real symbols: some have lowercase letters, and AMPT/AMPt is one of
	// hundreds of pairs that differ only in case.
	l := NewList([]string{"AAPL", "ETH/USD", "DOGE/USD", "RY", "0xBTC/USD", "AMPT", "AMPt", "AUD/USD", "XAGg/USD", "XAG/USD"})
	tests := []struct {
		sym, want string // want "" means the symbol is fine
	}{
		{"AAPL", ""},
		{"0xBTC/USD", ""},
		{"AMPt", ""},
		{"XAGg/USD", ""},
		{"eth/usd", `"eth/usd" is not a symbol; use "ETH/USD"`},
		{"0XBTC/USD", `"0XBTC/USD" is not a symbol; use "0xBTC/USD"`},
		{"ampt", `"ampt" is not a symbol; use "AMPT" or "AMPt"`},
		{"DOGE/USD:Binance", `"DOGE/USD:Binance" has an exchange suffix, which is not supported; use the plain symbol "DOGE/USD"`},
		{"RY:TSX", `"RY:TSX" has an exchange suffix, which is not supported; use the plain symbol "RY"`},
		{"doge/usd:Binance", `"doge/usd:Binance" has an exchange suffix, which is not supported; use the plain symbol "DOGE/USD"`},
		{"NOPE:TSX", `"NOPE:TSX" has an exchange suffix, which is not supported, and "NOPE" is an unknown symbol; ` + wantHint},
		{"AUDUSD", `"AUDUSD" is an unknown symbol; ` + wantHint},
		{":TSX", `":TSX" is an unknown symbol; ` + wantHint},
	}
	for _, tt := range tests {
		err := l.Check(tt.sym)
		switch {
		case tt.want == "" && err != nil:
			t.Errorf("Check(%q) = %v, want nil", tt.sym, err)
		case tt.want != "" && (err == nil || err.Error() != tt.want):
			t.Errorf("Check(%q) = %v\nwant %s", tt.sym, err, tt.want)
		}
	}
}

func TestListListsEverySpelling(t *testing.T) {
	l := NewList([]string{"ABC", "AbC", "abc"})
	want := `"aBc" is not a symbol; use "ABC", "AbC" or "abc"`
	if err := l.Check("aBc"); err == nil || err.Error() != want {
		t.Fatalf("Check = %v\nwant %s", err, want)
	}
}

func TestNewListDropsBlanksRepeatsAndLineBreaks(t *testing.T) {
	l := NewList([]string{"AAPL", "", "AAPL", "MSFT", "BAD\nLINE", "aapl"})
	if l.Len() != 3 {
		t.Fatalf("Len = %d, want 3 (AAPL, aapl, MSFT)", l.Len())
	}
	if err := l.Check("BAD\nLINE"); err == nil {
		t.Fatal("a symbol with a line break is on the list")
	}
}
