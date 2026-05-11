package store

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/gradientzero/comby/v3"
	"github.com/redis/go-redis/v9"
)

// SnapshotStoreRedisOption configures the Redis snapshot store.
type SnapshotStoreRedisOption func(*snapshotStoreRedisConfig)

type snapshotStoreRedisConfig struct {
	PoolSize     int
	MinIdleConns int
	MaxIdleConns int
	MaxRetries   int
	WriteTimeout time.Duration
}

// SnapshotStoreRedisWithPoolSize sets the maximum number of socket connections.
func SnapshotStoreRedisWithPoolSize(n int) SnapshotStoreRedisOption {
	return func(c *snapshotStoreRedisConfig) { c.PoolSize = n }
}

// SnapshotStoreRedisWithMinIdleConns sets the minimum number of idle connections.
func SnapshotStoreRedisWithMinIdleConns(n int) SnapshotStoreRedisOption {
	return func(c *snapshotStoreRedisConfig) { c.MinIdleConns = n }
}

// SnapshotStoreRedisWithMaxIdleConns sets the maximum number of idle connections.
func SnapshotStoreRedisWithMaxIdleConns(n int) SnapshotStoreRedisOption {
	return func(c *snapshotStoreRedisConfig) { c.MaxIdleConns = n }
}

// SnapshotStoreRedisWithMaxRetries sets the maximum number of retries.
func SnapshotStoreRedisWithMaxRetries(n int) SnapshotStoreRedisOption {
	return func(c *snapshotStoreRedisConfig) { c.MaxRetries = n }
}

// SnapshotStoreRedisWithWriteTimeout sets the timeout for write operations.
func SnapshotStoreRedisWithWriteTimeout(d time.Duration) SnapshotStoreRedisOption {
	return func(c *snapshotStoreRedisConfig) { c.WriteTimeout = d }
}

// Make sure it implements interfaces
var _ comby.SnapshotStore = (*snapshotStoreRedis)(nil)

// redisSnapshotPrefix is the key prefix used for all snapshot entries in Redis.
const redisSnapshotPrefix = "snapshot:"

type snapshotStoreRedis struct {
	redisClient  *redis.Client
	redisOptions *redis.Options
	config       snapshotStoreRedisConfig
}

func NewSnapshotStoreRedis(addr string, password string, db int, opts ...SnapshotStoreRedisOption) comby.SnapshotStore {
	s := &snapshotStoreRedis{
		redisOptions: &redis.Options{
			Addr:     addr,
			Password: password,
			DB:       db,
		},
	}
	for _, opt := range opts {
		opt(&s.config)
	}
	return s
}

func (s *snapshotStoreRedis) Init(ctx context.Context) error {
	// Apply pool settings from config, falling back to sensible defaults.
	if s.config.PoolSize > 0 {
		s.redisOptions.PoolSize = s.config.PoolSize
	} else if s.redisOptions.PoolSize == 0 {
		s.redisOptions.PoolSize = 20
	}

	if s.config.MinIdleConns > 0 {
		s.redisOptions.MinIdleConns = s.config.MinIdleConns
	} else if s.redisOptions.MinIdleConns == 0 {
		s.redisOptions.MinIdleConns = 2
	}

	if s.config.MaxIdleConns > 0 {
		s.redisOptions.MaxIdleConns = s.config.MaxIdleConns
	} else if s.redisOptions.MaxIdleConns == 0 {
		s.redisOptions.MaxIdleConns = 10
	}

	if s.config.MaxRetries > 0 {
		s.redisOptions.MaxRetries = s.config.MaxRetries
	} else if s.redisOptions.MaxRetries == 0 {
		s.redisOptions.MaxRetries = 3
	}

	if s.config.WriteTimeout > 0 {
		s.redisOptions.WriteTimeout = s.config.WriteTimeout
	} else if s.redisOptions.WriteTimeout == 0 {
		s.redisOptions.WriteTimeout = 3 * time.Second
	}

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
