package store

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/gradientzero/comby/v2"
	"github.com/redis/go-redis/v9"
)

// Make sure it implements interfaces
var _ comby.SnapshotStore = (*snapshotStoreRedis)(nil)

// redisSnapshotPrefix is the key prefix used for all snapshot entries in Redis.
const redisSnapshotPrefix = "snapshot:"

type snapshotStoreRedis struct {
	redisClient  *redis.Client
	redisOptions *redis.Options
}

func NewSnapshotStoreRedis(addr string, password string, db int) comby.SnapshotStore {
	return &snapshotStoreRedis{
		redisOptions: &redis.Options{
			Addr:     addr,
			Password: password,
			DB:       db,
		},
	}
}

func (s *snapshotStoreRedis) Init(ctx context.Context) error {
	s.redisClient = redis.NewClient(s.redisOptions)
	return nil
}

func (s *snapshotStoreRedis) Save(ctx context.Context, model *comby.SnapshotStoreModel) error {
	if model == nil {
		return fmt.Errorf("snapshot model is nil")
	}

	data, err := json.Marshal(model)
	if err != nil {
		return fmt.Errorf("failed to marshal snapshot: %w", err)
	}

	key := redisSnapshotPrefix + model.AggregateUuid
	return s.redisClient.Set(ctx, key, data, 0).Err()
}

func (s *snapshotStoreRedis) GetLatest(ctx context.Context, aggregateUuid string) (*comby.SnapshotStoreModel, error) {
	key := redisSnapshotPrefix + aggregateUuid
	val, err := s.redisClient.Get(ctx, key).Result()
	if err == redis.Nil {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	var model comby.SnapshotStoreModel
	if err := json.Unmarshal([]byte(val), &model); err != nil {
		return nil, fmt.Errorf("failed to unmarshal snapshot: %w", err)
	}
	return &model, nil
}

func (s *snapshotStoreRedis) Delete(ctx context.Context, aggregateUuid string) error {
	key := redisSnapshotPrefix + aggregateUuid
	return s.redisClient.Del(ctx, key).Err()
}

func (s *snapshotStoreRedis) Close(ctx context.Context) error {
	if s.redisClient != nil {
		return s.redisClient.Close()
	}
	return nil
}
