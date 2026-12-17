// Package adapters provides production-grade implementations of the pipeline
// ports backed by Redis, Kafka, HTTP services, etc.

package adapters

import (
	"context"
	"encoding/json"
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
			Addr:     addr,
			Password: password,
			DB:       db,
		}),
		ttl: ttl,
	}
}

func key(tenantID, fingerprint string) string {
	return "itom:alert:" + tenantID + "|" + fingerprint
}

func (r *RedisStore) Get(ctx context.Context, tenantID, fingerprint string) (*pipeline.Alert, bool, error) {
	val, err := r.client.HGetAll(ctx, key(tenantID, fingerprint)).Result()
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

func (r *RedisStore) Put(ctx context.Context, a *Alert, _ time.Duration) error {
	fields, err := alertToHash(a)
	if err != nil {
		return err
	}
	if err := r.client.HSet(ctx, key(a.TenantID, a.Fingerprint), fields).Err(); err != nil {
		return err
	}
	return r.client.Expire(ctx, key(a.TenantID, a.Fingerprint), r.ttl).Err()
}

func (r *RedisStore) Delete(ctx context.Context, tenantID, fingerprint string) error {
	return r.client.Del(ctx, key(tenantID, fingerprint)).Err()
}

// alertToHash converts a pipeline.Alert to flat string fields for Redis HMSET.
func alertToHash(a *Alert) (map[string]interface{}, error) {
	b, err := json.Marshal(a)
	if err != nil {
		return nil, err
	}
	var m map[string]interface{}
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, err
	}
	out := make(map[string]interface{}, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out, nil
}

// hashToAlert converts Redis hash fields back into a pipeline.Alert.
func hashToHash(val map[string]string) map[string]interface{} {
	m := make(map[string]interface{}, len(val))
	for k, v := range val {
		m[k] = v
	}
	return m
}

func hashToAlert(val map[string]string, a *Alert) error {
	b, err := json.Marshal(hashToHash(val))
	if err != nil {
		return err
	}
	return json.Unmarshal(b, a)
}
