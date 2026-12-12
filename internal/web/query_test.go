package web

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/gin-gonic/gin"
)

func TestAllowQuery(t *testing.T) {
	r := newTestRouter()
	served := 0
	ok := func(c *gin.Context) { served++; c.Status(http.StatusNoContent) }
	r.GET("/alerts", AllowQuery("since", "limit"), ok)
	r.GET("/none", AllowQuery(), ok)

	tests := []struct {
		path string
		want string // the error; "" means the handler serves it
	}{
		{"/alerts", ""},
		{"/alerts?", ""},
		{"/alerts?since=2026-12-12T15:00:00Z&limit=5", ""},
		{"/alerts?since=", ""},
		{"/alerts?rule_id=x", `unknown query parameter "rule_id"; this endpoint takes since, limit`},
		{"/alerts?since=1&Limit=5", `unknown query parameter "Limit"; this endpoint takes since, limit`},
		{"/alerts?=5", `unknown query parameter ""; this endpoint takes since, limit`},
		{"/alerts?limit=5&limit=10", `query parameter "limit" is repeated; send it once`},
		{"/alerts?since=%zz", `query string: invalid URL escape "%zz"; separate parameters with & and percent-encode special characters`},
		{"/alerts?since=1;limit=2", `query string: invalid semicolon separator in query; separate parameters with & and percent-encode special characters`},
		{"/none", ""},
		{"/none?days=5", `unknown query parameter "days"; this endpoint takes none`},
	}
	for _, tt := range tests {
		served = 0
		w := serve(r, http.MethodGet, tt.path, "")
		var out struct{ Error string }
		_ = json.Unmarshal(w.Body.Bytes(), &out)
		switch {
		case tt.want == "" && (w.Code != http.StatusNoContent || served != 1):
			t.Errorf("GET %s = %d %s, want it served", tt.path, w.Code, w.Body)
		case tt.want != "" && (w.Code != http.StatusBadRequest || out.Error != tt.want || served != 0):
			t.Errorf("GET %s = %d %q (served %d times)\nwant 400 %q and no handler", tt.path, w.Code, out.Error, served, tt.want)
		}
	}
}
