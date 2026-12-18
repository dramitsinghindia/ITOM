// Package adapters provides production-grade implementations of the pipeline
// ports backed by Redis, Kafka, HTTP services, etc.

package adapters

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
	"itom/go/pipeline"
)

// RedisStore is a Redis-backed implementation of pipeline.DedupStore.
//
// Each alert is stored as a hash at key "itom:alert:<tenant>|<fingerprint>"
// with a TTL equal to StaleAfter. Fields mirror pipeline.Alert.
type RedisStore struct {
	client *redis.Client
	ttl    time.Duration
}

func NewRedisStore(addr, password string, db int, ttl time.Duration) *RedisStore {
	return &RedisStore{
		client: redis.NewClient(&redis.Options{
			Addr:         addr,
			Password:     password,
			DB:           db,
			DialTimeout:  3 * time.Second,
			ReadTimeout:  2 * time.Second,
			WriteTimeout: 2 * time.Second,
		}),
		ttl: ttl,
	}
}

func dedupRedisKey(tenantID, fingerprint string) string {
	return "itom:alert:" + tenantID + "|" + fingerprint
}

func (r *RedisStore) Ping(ctx context.Context) error {
	return r.client.Ping(ctx).Err()
}

func (r *RedisStore) Close() error {
	return r.client.Close()
}

func (r *RedisStore) Get(ctx context.Context, tenantID, fingerprint string) (*pipeline.Alert, bool, error) {
	val, err := r.client.HGetAll(ctx, dedupRedisKey(tenantID, fingerprint)).Result()
	if err != nil {
		return nil, false, err
	}
	if len(val) == 0 {
		return nil, false, nil
	}
	var a pipeline.Alert
	if err := hashToAlert(val, &a); err != nil {
		return nil, false, err
	}
	return &a, true, nil
}

func (r *RedisStore) Put(ctx context.Context, a *pipeline.Alert, ttl time.Duration) error {
	effectiveTTL := ttl
	if effectiveTTL <= 0 {
		effectiveTTL = r.ttl
	}
	fields := alertToHash(a)
	k := dedupRedisKey(a.TenantID, a.Fingerprint)
	pipe := r.client.TxPipeline()
	pipe.HSet(ctx, k, fields)
	if effectiveTTL > 0 {
		pipe.Expire(ctx, k, effectiveTTL)
	}
	_, err := pipe.Exec(ctx)
	return err
}

func (r *RedisStore) Delete(ctx context.Context, tenantID, fingerprint string) error {
	return r.client.Del(ctx, dedupRedisKey(tenantID, fingerprint)).Err()
}

func alertToHash(a *pipeline.Alert) map[string]interface{} {
	return map[string]interface{}{
		"alert_id":      a.AlertID,
		"tenant_id":     a.TenantID,
		"fingerprint":   a.Fingerprint,
		"ci_id":         a.CIID,
		"check_name":    a.CheckName,
		"event_class":   a.EventClass,
		"severity":      string(a.Severity),
		"state":         string(a.State),
		"first_seen_at": a.FirstSeen.UTC().Format(time.RFC3339Nano),
		"last_seen_at":  a.LastSeen.UTC().Format(time.RFC3339Nano),
		"event_count":   strconv.FormatInt(a.EventCount, 10),
		"suppressed_by": a.SuppressedBy,
		"summary":       a.Summary,
	}
}

func hashToAlert(val map[string]string, a *pipeline.Alert) error {
	count, err := strconv.ParseInt(val["event_count"], 10, 64)
	if err != nil {
		return fmt.Errorf("invalid event_count %q: %w", val["event_count"], err)
	}
	firstSeen, err := time.Parse(time.RFC3339Nano, val["first_seen_at"])
	if err != nil {
		return fmt.Errorf("invalid first_seen_at %q: %w", val["first_seen_at"], err)
	}
	lastSeen, err := time.Parse(time.RFC3339Nano, val["last_seen_at"])
	if err != nil {
		return fmt.Errorf("invalid last_seen_at %q: %w", val["last_seen_at"], err)
	}
	*a = pipeline.Alert{
		AlertID:      val["alert_id"],
		TenantID:     val["tenant_id"],
		Fingerprint:  val["fingerprint"],
		CIID:         val["ci_id"],
		CheckName:    val["check_name"],
		EventClass:   val["event_class"],
		Severity:     pipeline.Severity(val["severity"]),
		State:        pipeline.AlertState(val["state"]),
		FirstSeen:    firstSeen,
		LastSeen:     lastSeen,
		EventCount:   count,
		SuppressedBy: val["suppressed_by"],
		Summary:      val["summary"],
	}
	return nil
}

// compile-time interface check
var _ pipeline.DedupStore = (*RedisStore)(nil)
