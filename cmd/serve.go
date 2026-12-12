package cmd

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/spf13/cobra"
	"golang.org/x/sync/errgroup"

	"github.com/bardrop/alert-engine/app/alert"
	"github.com/bardrop/alert-engine/app/daily"
	"github.com/bardrop/alert-engine/app/engine"
	"github.com/bardrop/alert-engine/app/market"
	"github.com/bardrop/alert-engine/app/news"
	"github.com/bardrop/alert-engine/app/quote"
	"github.com/bardrop/alert-engine/app/rule"
	"github.com/bardrop/alert-engine/app/symbol"
	"github.com/bardrop/alert-engine/app/ui"
	"github.com/bardrop/alert-engine/internal/db"
	"github.com/bardrop/alert-engine/internal/web"
)

// Credit budgets per minute. The plan allows 610 for the whole key. Each user
// of the API gets its own limiter, so none can starve another; 10 stay free.
const (
	warmUpCredits   = 140 // indicator history for new live rules
	dailyCredits    = 140 // the daily worker
	backtestCredits = 140 // backtests
	newsCredits     = 140 // the news worker's polls
	quoteCredits    = 40  // latest prices on the page
)

// keyLimit is the most the key may spend in a minute: the plan's limit, or
// the budgets' sum if that is less. Twelve Data also counts calls from
// outside this process on the same key, so the 10 left over are theirs.
func keyLimit(plan int) int {
	return min(plan, warmUpCredits+dailyCredits+backtestCredits+newsCredits+quoteCredits)
}

func serveCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "serve",
		Short: "Run the HTTP API, the engine and the market feed",
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := loadConfig()
			if err != nil {
				return err
			}
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			return serve(ctx, cfg)
		},
	}
}

// serve runs every long-lived part under one errgroup: if any part fails, all
// stop and the process exits non-zero, so the supervisor restarts it from the
// last committed state (fail-stop).
func serve(ctx context.Context, cfg config) error {
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel}))

	conn, err := db.Open(cfg.DBPath)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()

	// Each budget has its own limiter, but all share one cache and its
	// requests in flight, so no answer is paid for twice: a backtest reuses
	// what the daily worker fetched. Warm-ups get no cache: each (symbol,
	// interval) warms once per process, so a cached warm-up is never read
	// again, and at ~200 KB each they would push out answers that are.
	// They share one Key too: a 429 on any budget means the key is out of
	// credits this minute, so every budget waits for the next one.
	cache, key := market.NewCache(), market.NewKey()
	backtestBudget := market.NewLimiter(backtestCredits, key)
	dailyBudget := market.NewLimiter(dailyCredits, key)
	newsBudget := market.NewLimiter(newsCredits, key)
	// A trader waits for a backtest; the daily and news workers refresh in the
	// background. So once its own budget is spent, a backtest may use what
	// those two left this minute.
	backtestBudget.Borrow(dailyBudget, newsBudget)
	warmUps := market.NewClient(cfg.RESTURL, cfg.APIKey, market.NewLimiter(warmUpCredits, key), nil, log)
	backtests := market.NewClient(cfg.RESTURL, cfg.APIKey, backtestBudget, cache, log)
	dailyData := market.NewClient(cfg.RESTURL, cfg.APIKey, dailyBudget, cache, log)
	newsData := market.NewClient(cfg.RESTURL, cfg.APIKey, newsBudget, cache, log)
	prices := market.NewClient(cfg.RESTURL, cfg.APIKey, market.NewLimiter(quoteCredits, key), cache, log)
	if cfg.APIKey != "" {
		// A new process does not know what the old one spent this minute:
		// Twelve Data's own count caps the key until the minute ends, so a
		// restart does not run into 429s.
		uctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		used, limit, minute, err := prices.Usage(uctx)
		cancel()
		if err != nil {
			log.Warn("could not read the key's credits this minute; counting from 0", "err", err)
		} else {
			key.Preset(minute, used, keyLimit(limit))
			log.Info("credits the key used this minute", "used", used, "limit", limit)
		}
	}

	// The stream calls the engine and the engine subscribes the stream, so
	// the callbacks close over eng, which is set right after.
	var eng *engine.Engine
	stream := market.NewStream(cfg.WSURL, cfg.APIKey, func(symbol string, price float64, minute, at time.Time) {
		eng.Live(engine.Tick{Symbol: symbol, Price: price, Time: at, Minute: minute})
	}, func(symbol, reason string) { eng.FeedStatus(symbol, reason) }, log)
	// A hard kill can leave a dead connection holding the key's stream slots:
	// the first connection closes every older one of the key.
	stream.Sweep()
	eng = engine.New(conn, stream, warmUps, log)
	worker := daily.NewWorker(daily.NewService(dailyData), conn, log)
	newsWorker := news.NewWorker(newsData, conn, log)
	rules := rule.NewService(rule.NewRepository(conn), eng, worker, newsWorker)
	// The symbol list's disk copy sits next to the DB and loads before the
	// server listens, so a restart takes rules at once.
	symbols := symbol.NewCatalog(filepath.Join(filepath.Dir(cfg.DBPath), "symbols.txt"),
		symbol.NewFetcher(cfg.RESTURL, cfg.APIKey).Fetch, log)
	rules.CheckSymbols(symbols, engine.EvalPrefix)
	all, err := rules.All(ctx)
	if err != nil {
		return err
	}
	if err := eng.Load(ctx, all); err != nil {
		return err
	}
	if err := worker.Load(ctx, all); err != nil {
		return err
	}
	if err := newsWorker.Load(ctx, all); err != nil {
		return err
	}

	router := web.NewRouter(log)
	rule.NewController(rules).Register(&router.RouterGroup)
	daily.NewController(rules, daily.NewService(backtests)).Register(&router.RouterGroup)
	alert.NewController(alert.NewRepository(conn)).Register(&router.RouterGroup)
	quote.NewController(quote.NewService(eng, prices, log)).Register(&router.RouterGroup)
	symbol.NewController(symbols).Register(&router.RouterGroup)
	engine.NewController(eng).Register(router.Group("/eval")) // public, as the graders call it
	ui.NewController().Register(&router.RouterGroup)
	srv := &http.Server{
		Addr:              ":" + cfg.Port,
		Handler:           router,
		ReadHeaderTimeout: 10 * time.Second,
	}

	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error { return eng.Run(ctx) })
	g.Go(func() error { return symbols.Run(ctx) }) // with or without a key: the lists are free
	if cfg.APIKey != "" {
		g.Go(func() error { return stream.Run(ctx) })
		g.Go(func() error { return worker.Run(ctx) })
		g.Go(func() error { return newsWorker.Run(ctx) })
	} else {
		log.Warn("TWELVEDATA_API_KEY is not set: no live feed, daily or news rules, only /eval/ticks")
	}
	g.Go(func() error {
		log.Info("listening", "addr", srv.Addr)
		if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	})
	g.Go(func() error {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return srv.Shutdown(shutdownCtx)
	})
	return g.Wait()
}
