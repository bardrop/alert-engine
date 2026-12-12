package cmd

import "testing"

func TestConfigTwelveDataURLs(t *testing.T) {
	t.Setenv("TWELVEDATA_REST_URL", "")
	t.Setenv("TWELVEDATA_WS_URL", "")
	cfg, err := loadConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.RESTURL != "https://api.twelvedata.com" || cfg.WSURL != "wss://ws.twelvedata.com/v1/quotes/price" {
		t.Errorf("defaults = %q, %q; want the real Twelve Data URLs", cfg.RESTURL, cfg.WSURL)
	}

	// A load test points the engine at a fake Twelve Data.
	t.Setenv("TWELVEDATA_REST_URL", "http://127.0.0.1:9000")
	t.Setenv("TWELVEDATA_WS_URL", "ws://127.0.0.1:9000/v1/quotes/price")
	if cfg, err = loadConfig(); err != nil {
		t.Fatal(err)
	}
	if cfg.RESTURL != "http://127.0.0.1:9000" || cfg.WSURL != "ws://127.0.0.1:9000/v1/quotes/price" {
		t.Errorf("from env = %q, %q", cfg.RESTURL, cfg.WSURL)
	}
}
