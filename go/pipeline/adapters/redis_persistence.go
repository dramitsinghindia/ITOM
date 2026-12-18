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

// RedisPersistence implements pipeline.GroupStore on top of Redis so multiple
// stateless/replicated pipeline pods share groups, unbound alerts, and RCA feedback.
type RedisPersistence struct {
	client *redis.Client
	ttl    time.Duration
}

func NewRedisPersistence(addr, password string, db int, ttl time.Duration) *RedisPersistence {
	if ttl <= 0 {
		ttl = 7 * 24 * time.Hour
	}
	return &RedisPersistence{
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

func (r *RedisPersistence) Ping(ctx context.Context) error { return r.client.Ping(ctx).Err() }
func (r *RedisPersistence) Close() error                   { return r.client.Close() }

func groupKey(id string) string           { return "itom:group:" + id }
func tenantGroupsKey(tenant string) string { return "itom:tenant_groups:" + tenant }
func unboundKey(tenant string) string     { return "itom:unbound:" + tenant }
func feedbackKey(tenant string) string    { return "itom:feedback:" + tenant }

func (r *RedisPersistence) StoreGroup(ctx context.Context, g *pipeline.Group) error {
	status := g.Status
	if status == "" {
		status = "open"
	}
	sg := &pipeline.StoredGroup{
		GroupID:      g.GroupID,
		TenantID:     g.TenantID,
		Status:       status,
		OpenedAt:     g.OpenedAt,
		LastActivity: g.LastActivity,
		AlertCount:   len(g.Alerts),
		RawEvents:    g.RawEvents,
		RootCause:    g.RootCause,
		Candidates:   g.Candidates,
		Alerts:       g.Alerts,
	}
	if sg.Candidates == nil {
		sg.Candidates = []pipeline.RCACandidate{}
	}
	data, err := json.Marshal(sg)
	if err != nil {
		return err
	}
	pipe := r.client.TxPipeline()
	pipe.Set(ctx, groupKey(g.GroupID), data, r.ttl)
	pipe.SAdd(ctx, tenantGroupsKey(g.TenantID), g.GroupID)
	pipe.SAdd(ctx, "itom:all_groups", g.GroupID)
	for _, mergedID := range g.MergedGroupIDs {
		pipe.Del(ctx, groupKey(mergedID))
		pipe.SRem(ctx, tenantGroupsKey(g.TenantID), mergedID)
		pipe.SRem(ctx, "itom:all_groups", mergedID)
	}
	_, err = pipe.Exec(ctx)
	return err
}

func (r *RedisPersistence) GetGroup(ctx context.Context, groupID string) (*pipeline.StoredGroup, bool, error) {
	raw, err := r.client.Get(ctx, groupKey(groupID)).Bytes()
	if err == redis.Nil {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	var sg pipeline.StoredGroup
	if err := json.Unmarshal(raw, &sg); err != nil {
		return nil, false, err
	}
	return &sg, true, nil
}

func (r *RedisPersistence) ListGroups(ctx context.Context, tenantID string) ([]*pipeline.StoredGroup, error) {
	ids, err := r.client.SMembers(ctx, tenantGroupsKey(tenantID)).Result()
	if err != nil {
		return nil, err
	}
	out := []*pipeline.StoredGroup{}
	for _, id := range ids {
		g, ok, err := r.GetGroup(ctx, id)
		if err != nil {
			return nil, err
		}
		if ok {
			out = append(out, g)
		}
	}
	return out, nil
}

func (r *RedisPersistence) GroupsCount(ctx context.Context) int {
	n, err := r.client.SCard(ctx, "itom:all_groups").Result()
	if err != nil {
		return 0
	}
	return int(n)
}

func (r *RedisPersistence) RecordUnbound(ctx context.Context, a *pipeline.Alert) error {
	data, err := json.Marshal(a)
	if err != nil {
		return err
	}
	return r.client.HSet(ctx, unboundKey(a.TenantID), a.AlertID, data).Err()
}

func (r *RedisPersistence) ListUnbound(ctx context.Context, tenantID string) ([]*pipeline.Alert, error) {
	vals, err := r.client.HGetAll(ctx, unboundKey(tenantID)).Result()
	if err != nil {
		return nil, err
	}
	out := []*pipeline.Alert{}
	for _, raw := range vals {
		var a pipeline.Alert
		if err := json.Unmarshal([]byte(raw), &a); err == nil {
			out = append(out, &a)
		}
	}
	return out, nil
}

func (r *RedisPersistence) DeleteUnbound(ctx context.Context, tenantID, alertID string) (*pipeline.Alert, bool, error) {
	raw, err := r.client.HGet(ctx, unboundKey(tenantID), alertID).Bytes()
	if err == redis.Nil {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	var a pipeline.Alert
	if err := json.Unmarshal(raw, &a); err != nil {
		return nil, false, err
	}
	if err := r.client.HDel(ctx, unboundKey(tenantID), alertID).Err(); err != nil {
		return nil, false, err
	}
	return &a, true, nil
}

func (r *RedisPersistence) RecordRCAFeedback(ctx context.Context, fb *pipeline.RCAFeedback) error {
	data, err := json.Marshal(fb)
	if err != nil {
		return err
	}
	return r.client.RPush(ctx, feedbackKey(fb.TenantID), data).Err()
}

func (r *RedisPersistence) ListRCAFeedback(ctx context.Context, tenantID string) ([]*pipeline.RCAFeedback, error) {
	vals, err := r.client.LRange(ctx, feedbackKey(tenantID), 0, -1).Result()
	if err != nil {
		return nil, err
	}
	out := []*pipeline.RCAFeedback{}
	for _, raw := range vals {
		var fb pipeline.RCAFeedback
		if err := json.Unmarshal([]byte(raw), &fb); err == nil {
			out = append(out, &fb)
		}
	}
	return out, nil
}

var _ pipeline.GroupStore = (*RedisPersistence)(nil)
