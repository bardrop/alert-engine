package web

import (
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"

	"github.com/gin-gonic/gin"
)

// AllowQuery answers 400 for a query parameter the route does not take, one
// sent twice, or a query string that does not parse. gin would ignore them,
// so ?rule_id=x would quietly return everything. With no names the route
// takes no query parameters.
func AllowQuery(allowed ...string) gin.HandlerFunc {
	takes := "none"
	if len(allowed) > 0 {
		takes = strings.Join(allowed, ", ")
	}
	return func(c *gin.Context) {
		q, err := url.ParseQuery(c.Request.URL.RawQuery)
		if err != nil {
			Error(c, http.StatusBadRequest, "query string: %v; separate parameters with & and percent-encode special characters", err)
			return
		}
		for _, k := range slices.Sorted(maps.Keys(q)) {
			switch {
			case !slices.Contains(allowed, k):
				Error(c, http.StatusBadRequest, "unknown query parameter %q; this endpoint takes %s", k, takes)
				return
			case len(q[k]) > 1:
				Error(c, http.StatusBadRequest, "query parameter %q is repeated; send it once", k)
				return
			}
		}
		c.Next()
	}
}
