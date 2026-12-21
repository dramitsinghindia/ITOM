// Package main is the entry point for the ITOM alert pipeline service.
package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"itom/go/pipeline"
	"itom/go/pipeline/adapters"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "-healthcheck" {
		port := envOr("PORT", "8080")
		client := &http.Client{Timeout: 2 * time.Second}
		resp, err := client.Get("http://127.0.0.1:" + port + "/v1/ready")
		if err != nil || resp.StatusCode != http.StatusOK {
			os.Exit(1)
		}
		os.Exit(0)
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	s := pipeline.NewServer()

	defaultTenant := envOr("TENANT_ID", "default")
	requireAuth := strings.EqualFold(os.Getenv("REQUIRE_AUTH"), "true")
	allowDevSecret := strings.EqualFold(os.Getenv("ALLOW_DEV_SECRET"), "true")
	apiKeys := parseAPIKeys(os.Getenv("API_KEYS"))
	jwtSecret := []byte(strings.TrimSpace(os.Getenv("JWT_SECRET")))
	jwtSecretsByKid := parseSecretsMap(os.Getenv("JWT_SECRETS_JSON"))
	if (requireAuth || strings.EqualFold(os.Getenv("ITOM_ENV"), "production")) && !allowDevSecret {
		if len(jwtSecret) > 0 && pipeline.IsWeakSecret(string(jwtSecret)) {
			logger.Error("refusing to start: JWT_SECRET is weak or a default development secret when REQUIRE_AUTH=true")
			os.Exit(1)
		}
		for kid, sec := range jwtSecretsByKid {
			if pipeline.IsWeakSecret(string(sec)) {
				logger.Error("refusing to start: JWT_SECRETS_JSON contains weak secret", "kid", kid)
				os.Exit(1)
			}
		}
		if len(jwtSecret) == 0 && len(jwtSecretsByKid) == 0 && len(apiKeys) == 0 && strings.TrimSpace(os.Getenv("OIDC_JWKS_URL")) == "" && strings.TrimSpace(os.Getenv("OIDC_JWKS_JSON")) == "" {
			logger.Error("refusing to start: REQUIRE_AUTH=true requires JWT_SECRET, JWT_SECRETS_JSON, OIDC_JWKS_URL, or API_KEYS")
			os.Exit(1)
		}
	}
	var jwksProvider *pipeline.JWKSProvider
	if jwksURL := strings.TrimSpace(os.Getenv("OIDC_JWKS_URL")); jwksURL != "" || os.Getenv("OIDC_JWKS_JSON") != "" {
		var err error
		jwksProvider, err = pipeline.NewJWKSProvider(jwksURL, []byte(os.Getenv("OIDC_JWKS_JSON")), 5*time.Minute)
		if err != nil {
			logger.Error("failed to initialize OIDC JWKS", "err", err)
			os.Exit(1)
		}
	}

	s.MetricsToken = strings.TrimSpace(os.Getenv("METRICS_TOKEN"))
	s.Gateway.Tenants = pipeline.EnterpriseTenantResolver{
		JWTSecret:       jwtSecret,
		JWTSecretsByKid: jwtSecretsByKid,
		JWKS:            jwksProvider,
		APIKeys:         apiKeys,
		RequireAuth:     requireAuth,
		DefaultTenant:   defaultTenant,
	}

	if rps := parseFloatEnv("RATE_LIMIT_RPS", 0); rps > 0 {
		burst := int(parseFloatEnv("RATE_LIMIT_BURST", rps*2))
		s.Gateway.RateLimiter = pipeline.NewTenantRateLimiter(rps, burst)
	}
	if otlp := strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")); otlp != "" {
		s.Tracer = pipeline.NewOTLPExporter(otlp, "itom-pipeline")
	}

	if cors := os.Getenv("CORS_ORIGIN"); cors != "" {
		s.CORSOrigin = cors
	}

	// Seed demo CI bindings & topology; overridden if external CMDB/Topology URLs are provided.
	s.CIStore = pipeline.NewDynamicCIStore(map[string]string{
		"web01": "ci-web", "web02": "ci-web",
		"db01": "ci-db", "db02": "ci-db",
		"db-orders":    "db-orders",
		"app-cart":     "app-cart",
		"app-pay":      "app-pay",
		"app-catalog":  "app-catalog",
		"svc-checkout": "svc-checkout",
		"host-db1":     "host-db1",
		"api01":        "ci-api",
	})
	s.Gateway.CIs = s.CIStore

	dynTopo := pipeline.NewDynamicTopo(map[string][]string{
		"svc-checkout": {"app-cart", "app-pay", "app-catalog"},
		"app-cart":     {"db-orders"},
		"app-pay":      {"db-orders"},
		"app-catalog":  {"db-orders"},
		"db-orders":    {"host-db1"},
		"ci-web":       {"ci-api"},
		"ci-api":       {"ci-db"},
		"ci-db":        {"ci-host"},
		"ci-host":      {},
	})
	s.TopoStore = dynTopo
	s.Correlator.Topo = dynTopo
	s.Correlator.Changes = pipeline.RecentChanges{
		"ci-db":     time.Now().Add(-10 * time.Minute),
		"db-orders": time.Now().Add(-10 * time.Minute),
	}

	var closers []func() error

	if pgDSN := strings.TrimSpace(os.Getenv("POSTGRES_DSN")); pgDSN != "" {
		pg, err := adapters.NewPostgresGroupStore(pgDSN)
		if err != nil {
			logger.Error("failed to initialize Postgres store", "err", err)
			os.Exit(1)
		}
		s.Persistence = pg
		s.ReadyCheck = pg.Ping
		closers = append(closers, pg.Close)
		logger.Info("using PostgreSQL group persistence")
	} else if snapPath := strings.TrimSpace(os.Getenv("DATA_SNAPSHOT_PATH")); snapPath != "" {
		fp, err := pipeline.NewFileBackedPersistence(snapPath)
		if err != nil {
			logger.Error("failed to initialize file-backed persistence", "path", snapPath, "err", err)
			os.Exit(1)
		}
		s.Persistence = fp
		logger.Info("using file-backed persistence", "path", snapPath)
	}

	if redisAddr := strings.TrimSpace(os.Getenv("REDIS_ADDR")); redisAddr != "" && os.Getenv("USE_REDIS") == "true" {
		rs := adapters.NewRedisStore(redisAddr, os.Getenv("REDIS_PASSWORD"), 0, time.Hour)
		rp := adapters.NewRedisPersistence(redisAddr, os.Getenv("REDIS_PASSWORD"), 0, 7*24*time.Hour)
		s.Deduper.Store = rs
		s.Persistence = rp
		s.ReadyCheck = rp.Ping
		closers = append(closers, rs.Close, rp.Close)
		logger.Info("using Redis dedup & group persistence", "addr", redisAddr)
	}

	if brokers := strings.TrimSpace(os.Getenv("KAFKA_BROKERS")); brokers != "" && os.Getenv("USE_KAFKA") == "true" {
		brokerList := strings.Split(brokers, ",")
		kp := adapters.NewKafkaProducer(brokerList, pipeline.TopicNormalized)
		s.ExtraProducer = kp
		closers = append(closers, kp.Close)

		if os.Getenv("KAFKA_CONSUMER_ENABLED") == "true" {
			ctxWorker, cancelWorkers := context.WithCancel(context.Background())
			closers = append(closers, func() error { cancelWorkers(); return nil })

			dedupReader := adapters.NewKafkaReader(brokerList, pipeline.TopicNormalized, "itom-deduper")
			corrReader := adapters.NewKafkaReader(brokerList, pipeline.TopicDeduped, "itom-correlator")
			closers = append(closers, dedupReader.Close, corrReader.Close)

			go (&adapters.KafkaWorker{
				Reader: dedupReader,
				DLQ:    kp,
				Handler: func(ctx context.Context, _ string, value []byte) error {
					var ev pipeline.Event
					if err := json.Unmarshal(value, &ev); err != nil {
						return err
					}
					_, err := s.Deduper.Handle(ctx, &ev)
					return err
				},
			}).Run(ctxWorker)

			go (&adapters.KafkaWorker{
				Reader: corrReader,
				DLQ:    kp,
				Handler: func(ctx context.Context, _ string, value []byte) error {
					var alert pipeline.Alert
					if err := json.Unmarshal(value, &alert); err != nil {
						return err
					}
					if alert.State == pipeline.StateSuppressed || alert.CIID == "" {
						return nil
					}
					_, err := s.Correlator.Handle(ctx, &alert)
					return err
				},
			}).Run(ctxWorker)
			logger.Info("kafka consumer workers started", "brokers", brokers)
		}
	}

	if cmdbURL := strings.TrimSpace(os.Getenv("CMDB_URL")); cmdbURL != "" {
		s.Gateway.CIs = adapters.NewResilientCIResolver(
			adapters.NewCMDBCIResolver(cmdbURL, 2*time.Second),
			adapters.NewCircuitBreaker(5, 30*time.Second),
		)
	}
	if topoURL := strings.TrimSpace(os.Getenv("TOPOLOGY_URL")); topoURL != "" {
		s.Correlator.Topo = &adapters.ResilientTopology{
			Inner:   adapters.NewTopologyService(topoURL, 2*time.Second),
			Breaker: adapters.NewCircuitBreaker(5, 30*time.Second),
		}
	}
	if maintURL := strings.TrimSpace(os.Getenv("MAINTENANCE_URL")); maintURL != "" {
		s.Deduper.Maintenance = adapters.NewMaintenanceChecker(maintURL, 2*time.Second)
	}
	if changesURL := strings.TrimSpace(os.Getenv("CHANGES_URL")); changesURL != "" {
		s.Correlator.Changes = adapters.NewChangeLookup(changesURL, 2*time.Second).WithToken(strings.TrimSpace(os.Getenv("CHANGES_TOKEN")))
	}
	if webhookURL := strings.TrimSpace(os.Getenv("ORCHESTRATOR_WEBHOOK_URL")); webhookURL != "" {
		s.SetWebhook(webhookURL, strings.TrimSpace(os.Getenv("ORCHESTRATOR_WEBHOOK_KEY")), 5*time.Second)
		logger.Info("orchestrator correlation webhook enabled", "url", webhookURL)
	}

	var itsmBridge *adapters.ITSMBridge
	if itsmURL := strings.TrimSpace(os.Getenv("ITSM_URL")); itsmURL != "" {
		itsmBridge = adapters.NewITSMBridge(
			itsmURL,
			os.Getenv("ITSM_EMAIL"),
			os.Getenv("ITSM_PASSWORD"),
			os.Getenv("ITSM_TOKEN"),
			parseFloatEnv("ITSM_MIN_SCORE", 0.4),
			5*time.Second,
		)
		s.OnGroupLifecycle = func(_ context.Context, g *pipeline.Group) {
			go func() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if err := itsmBridge.HandleGroup(ctx, g); err != nil {
					logger.Warn("itsm bridge sync error", "group_id", g.GroupID, "err", err)
				}
			}()
		}
		logger.Info("ITSM bi-directional incident bridge enabled", "url", itsmURL)
	}

	var lokiCorrelator *adapters.LokiLogCorrelator
	if lokiURL := strings.TrimSpace(os.Getenv("LOKI_URL")); lokiURL != "" {
		lokiCorrelator = adapters.NewLokiLogCorrelator(lokiURL, 3*time.Second)
		logger.Info("Loki log correlation enabled", "url", lokiURL)
	}

	if itsmBridge != nil || lokiCorrelator != nil {
		s.PIRFetcher = func(ctx context.Context, g *pipeline.StoredGroup) map[string]interface{} {
			extra := map[string]interface{}{}
			if itsmBridge != nil {
				if ref, ok := itsmBridge.TicketForGroup(g.GroupID); ok {
					extra["itsm_ticket"] = ref
				}
			}
			if lokiCorrelator != nil {
				var cands []string
				if g.RootCause != nil && g.RootCause.CIID != "" {
					cands = append(cands, g.RootCause.CIID)
				}
				for _, a := range g.Alerts {
					if a != nil && a.Node != "" {
						cands = append(cands, a.Node)
					}
				}
				if logs := lokiCorrelator.QueryErrorBurst(ctx, g.TenantID, cands, g.OpenedAt.Add(-5*time.Minute), g.LastActivity.Add(2*time.Minute), 20); len(logs) > 0 {
					extra["correlated_logs"] = logs
				}
			}
			return extra
		}
	}

	ctxSweeper, cancelSweeper := context.WithCancel(context.Background())
	defer cancelSweeper()
	s.StartSweeper(ctxSweeper, time.Minute, 2*time.Hour)

	if syncURL := strings.TrimSpace(os.Getenv("CMDB_SYNC_URL")); syncURL != "" {
		(&adapters.CMDBSyncer{
			Endpoint: syncURL,
			Interval: time.Minute,
			CIs:      s.CIStore,
			Topo:     dynTopo,
		}).Start(ctxSweeper)
		logger.Info("CMDB/topology sync enabled", "url", syncURL)
	}

	port := envOr("PORT", "8080")
	addr := port
	if !strings.Contains(addr, ":") {
		addr = ":" + addr
	}

	httpServer := &http.Server{
		Addr:              addr,
		Handler:           s.Routes(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      0,
		IdleTimeout:       60 * time.Second,
	}

	go func() {
		logger.Info("ITOM alert pipeline starting", "addr", addr, "auth_required", requireAuth || len(apiKeys) > 0 || len(jwtSecret) > 0)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("server failed", "err", err)
			os.Exit(1)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop

	logger.Info("shutting down ITOM alert pipeline")
	cancelSweeper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := httpServer.Shutdown(ctx); err != nil {
		logger.Error("http shutdown error", "err", err)
	}
	for _, closeFn := range closers {
		if err := closeFn(); err != nil {
			logger.Error("resource close error", "err", err)
		}
	}
}

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func parseAPIKeys(raw string) map[string]string {
	out := map[string]string{}
	for _, pair := range strings.Split(raw, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		parts := strings.SplitN(pair, ":", 2)
		if len(parts) == 2 && strings.TrimSpace(parts[0]) != "" && strings.TrimSpace(parts[1]) != "" {
			out[strings.TrimSpace(parts[0])] = strings.TrimSpace(parts[1])
		}
	}
	return out
}

func parseSecretsMap(raw string) map[string][]byte {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	parsed := map[string]string{}
	if err := json.Unmarshal([]byte(raw), &parsed); err != nil {
		return nil
	}
	out := make(map[string][]byte, len(parsed))
	for k, v := range parsed {
		if strings.TrimSpace(v) != "" {
			out[k] = []byte(strings.TrimSpace(v))
		}
	}
	return out
}

func parseFloatEnv(key string, fallback float64) float64 {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	var v float64
	for i := 0; i < len(raw); i++ {
		if (raw[i] < '0' || raw[i] > '9') && raw[i] != '.' {
			return fallback
		}
	}
	// Parse simple decimal
	frac := 0.0
	div := 1.0
	seenDot := false
	for i := 0; i < len(raw); i++ {
		if raw[i] == '.' {
			seenDot = true
			continue
		}
		d := float64(raw[i] - '0')
		if !seenDot {
			v = v*10 + d
		} else {
			div *= 10
			frac += d / div
		}
	}
	return v + frac
}
