// Package main is the entry point for the ITOM alert pipeline service.
//
// Run with: go run ./go/cmd/pipeline
// Build with: go build -o bin/itom-pipeline ./go/cmd/pipeline
package main

import (
	"context"
	"log"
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
	s := pipeline.NewServer()

	defaultTenant := envOr("TENANT_ID", "default")
	requireAuth := strings.EqualFold(os.Getenv("REQUIRE_AUTH"), "true")
	apiKeys := parseAPIKeys(os.Getenv("API_KEYS"))
	s.Gateway.Tenants = pipeline.DevTenantResolver{
		APIKeys:       apiKeys,
		RequireAuth:   requireAuth,
		DefaultTenant: defaultTenant,
	}

	if cors := os.Getenv("CORS_ORIGIN"); cors != "" {
		s.CORSOrigin = cors
	}

	// Wire demo topology/CMDB/changes by default for out-of-the-box local operation,
	// overridden whenever production service endpoints are configured.
	s.Gateway.CIs = pipeline.CIByNode{
		"web01": "ci-web", "web02": "ci-web",
		"db01": "ci-db", "db02": "ci-db",
		"db-orders": "db-orders",
		"app-cart":  "app-cart",
		"app-pay":   "app-pay",
		"app-catalog": "app-catalog",
		"svc-checkout": "svc-checkout",
		"host-db1": "host-db1",
		"api01": "ci-api",
	}
	s.Correlator.Topo = pipeline.MemTopo{
		"svc-checkout": {"app-cart", "app-pay", "app-catalog"},
		"app-cart":     {"db-orders"},
		"app-pay":      {"db-orders"},
		"app-catalog":  {"db-orders"},
		"db-orders":    {"host-db1"},
		"ci-web":       {"ci-api"},
		"ci-api":       {"ci-db"},
		"ci-db":        {"ci-host"},
		"ci-host":      {},
	}
	s.Correlator.Changes = pipeline.RecentChanges{
		"ci-db":     time.Now().Add(-10 * time.Minute),
		"db-orders": time.Now().Add(-10 * time.Minute),
	}

	var closers []func() error

	if redisAddr := strings.TrimSpace(os.Getenv("REDIS_ADDR")); redisAddr != "" && os.Getenv("USE_REDIS") == "true" {
		rs := adapters.NewRedisStore(redisAddr, os.Getenv("REDIS_PASSWORD"), 0, time.Hour)
		s.Deduper.Store = rs
		s.ReadyCheck = rs.Ping
		closers = append(closers, rs.Close)
		log.Printf("using Redis dedup store at %s", redisAddr)
	}
	if brokers := strings.TrimSpace(os.Getenv("KAFKA_BROKERS")); brokers != "" && os.Getenv("USE_KAFKA") == "true" {
		kp := adapters.NewKafkaProducer(strings.Split(brokers, ","), pipeline.TopicNormalized)
		s.ExtraProducer = kp
		closers = append(closers, kp.Close)
		log.Printf("forwarding events to Kafka brokers %s", brokers)
	}
	if cmdbURL := strings.TrimSpace(os.Getenv("CMDB_URL")); cmdbURL != "" {
		s.Gateway.CIs = adapters.NewCMDBCIResolver(cmdbURL, 2*time.Second)
	}
	if topoURL := strings.TrimSpace(os.Getenv("TOPOLOGY_URL")); topoURL != "" {
		s.Correlator.Topo = adapters.NewTopologyService(topoURL, 2*time.Second)
	}
	if maintURL := strings.TrimSpace(os.Getenv("MAINTENANCE_URL")); maintURL != "" {
		s.Deduper.Maintenance = adapters.NewMaintenanceChecker(maintURL, 2*time.Second)
	}
	if changesURL := strings.TrimSpace(os.Getenv("CHANGES_URL")); changesURL != "" {
		s.Correlator.Changes = adapters.NewChangeLookup(changesURL, 2*time.Second)
	}
	if webhookURL := strings.TrimSpace(os.Getenv("ORCHESTRATOR_WEBHOOK_URL")); webhookURL != "" {
		s.SetWebhook(webhookURL, strings.TrimSpace(os.Getenv("ORCHESTRATOR_WEBHOOK_KEY")), 5*time.Second)
		log.Printf("orchestrator correlation webhook enabled: %s", webhookURL)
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
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	go func() {
		log.Printf("ITOM alert pipeline starting on %s (auth_required=%v)", addr, requireAuth || len(apiKeys) > 0)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("server failed: %v", err)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop

	log.Println("shutting down ITOM alert pipeline...")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := httpServer.Shutdown(ctx); err != nil {
		log.Printf("http shutdown error: %v", err)
	}
	for _, closeFn := range closers {
		if err := closeFn(); err != nil {
			log.Printf("resource close error: %v", err)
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
