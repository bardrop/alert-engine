package web

import (
	"log/slog"
	"net/netip"
	"sync"

	"github.com/gin-gonic/gin"
)

// maxClients bounds the client IPs ClientLog remembers: once it holds this
// many, it forgets them all and starts over.
const maxClients = 10_000

// ClientLog logs one line the first time each client IP is seen since the
// process started: msg "new client" with the ip, method and path. A watcher
// reads it to see when someone new starts calling. The IP comes from Fly's
// Fly-Client-IP header only; a request without it (Fly's health checks,
// calls from inside) or with a value that is not an IP logs nothing.
func ClientLog(log *slog.Logger) gin.HandlerFunc {
	var mu sync.Mutex
	seen := make(map[netip.Addr]struct{})
	return func(c *gin.Context) {
		if ip, err := netip.ParseAddr(c.GetHeader("Fly-Client-IP")); err == nil {
			mu.Lock()
			_, old := seen[ip]
			if !old {
				if len(seen) >= maxClients {
					clear(seen)
				}
				seen[ip] = struct{}{}
			}
			mu.Unlock()
			if !old {
				log.Info("new client", "ip", ip.String(), "method", c.Request.Method, "path", c.Request.URL.Path)
			}
		}
		c.Next()
	}
}
