package data

import (
	"context"
	"errors"
	"strconv"
	"time"

	"campuslink/internal/biz"

	"github.com/redis/go-redis/v9"
)

type RedisFeedRepo struct {
	base *MySQLData
	rdb  *redis.Client
}

func NewRedisClient(addr string) *redis.Client {
	return redis.NewClient(&redis.Options{Addr: addr})
}

func NewRedisFeedRepo(base *MySQLData, rdb *redis.Client) *RedisFeedRepo {
	return &RedisFeedRepo{base: base, rdb: rdb}
}

func (r *RedisFeedRepo) SaveBehavior(ctx context.Context, b biz.FeedBehavior) (bool, error) {
	accepted, err := r.base.SaveBehavior(ctx, b)
	if err != nil || !accepted {
		return accepted, err
	}
	item, err := r.base.FindItem(ctx, b.ItemID)
	if err == nil {
		_ = r.rdb.ZIncrBy(ctx, interestKey(b.UserID), behaviorWeight(b.EventType), item.CategoryID).Err()
		_ = r.rdb.Expire(ctx, interestKey(b.UserID), 30*24*time.Hour).Err()
	}
	return true, nil
}

func (r *RedisFeedRepo) HasExposure(ctx context.Context, userID, feedItemID int64) bool {
	ok, err := r.rdb.SIsMember(ctx, exposureKey(userID), feedItemID).Result()
	if err == nil {
		return ok
	}
	return r.base.HasExposure(ctx, userID, feedItemID)
}

func (r *RedisFeedRepo) SaveExposure(ctx context.Context, userID, feedItemID int64) error {
	if err := r.base.SaveExposure(ctx, userID, feedItemID); err != nil {
		return err
	}
	key := exposureKey(userID)
	pipe := r.rdb.Pipeline()
	pipe.SAdd(ctx, key, feedItemID)
	pipe.Expire(ctx, key, 72*time.Hour)
	_, _ = pipe.Exec(ctx)
	return nil
}

func (r *RedisFeedRepo) UserInterest(ctx context.Context, userID int64) map[string]float64 {
	values, err := r.rdb.ZRevRangeWithScores(ctx, interestKey(userID), 0, 49).Result()
	if err != nil || len(values) == 0 {
		return r.RefreshUserInterest(ctx, userID)
	}
	out := make(map[string]float64, len(values))
	for _, v := range values {
		out[v.Member] = v.Score
	}
	return out
}

func (r *RedisFeedRepo) RefreshUserInterest(ctx context.Context, userID int64) map[string]float64 {
	scores := r.base.RefreshUserInterest(ctx, userID)
	key := interestKey(userID)
	pipe := r.rdb.Pipeline()
	pipe.Del(ctx, key)
	for category, score := range scores {
		pipe.ZAdd(ctx, key, redis.Z{Score: score, Member: category})
	}
	pipe.Expire(ctx, key, 30*24*time.Hour)
	_, _ = pipe.Exec(ctx)
	return scores
}

func (r *RedisFeedRepo) LoadFeedRankWeights(ctx context.Context) (biz.FeedRankWeightSource, error) {
	values, err := r.rdb.HGetAll(ctx, "campuslink:feed:rank_weights").Result()
	if err != nil {
		return biz.FeedRankWeightSource{}, err
	}
	if len(values) == 0 {
		return biz.FeedRankWeightSource{}, errors.New("feed rank weight hash is empty")
	}
	defaults := biz.DefaultFeedRankWeights()
	weights := defaults
	apply := func(key string, target *float64) {
		if raw, ok := values[key]; ok {
			if v, err := strconv.ParseFloat(raw, 64); err == nil {
				*target = v
			}
		}
	}
	apply("category_interest_weight", &weights.CategoryInterest)
	apply("keyword_match_weight", &weights.KeywordMatch)
	apply("campus_match_weight", &weights.CampusMatch)
	apply("hot_score_weight", &weights.HotScore)
	apply("seller_credit_weight", &weights.SellerCredit)
	apply("freshness_weight", &weights.Freshness)
	apply("price_match_weight", &weights.PriceMatch)
	return biz.FeedRankWeightSource{Weights: weights, Source: "redis"}, nil
}

type RedisOfferLimiter struct {
	rdb    *redis.Client
	limit  int64
	window time.Duration
}

func NewRedisOfferLimiter(rdb *redis.Client, limit int64, window time.Duration) *RedisOfferLimiter {
	return &RedisOfferLimiter{rdb: rdb, limit: limit, window: window}
}

func (l *RedisOfferLimiter) Allow(key string) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	now := time.Now()
	redisKey := "rl:offer:" + key
	member := strconv.FormatInt(now.UnixNano(), 10)
	cutoff := now.Add(-l.window).UnixNano()
	script := redis.NewScript(`
redis.call('ZREMRANGEBYSCORE', KEYS[1], 0, ARGV[1])
local current = redis.call('ZCARD', KEYS[1])
if current >= tonumber(ARGV[2]) then
  return 0
end
redis.call('ZADD', KEYS[1], ARGV[3], ARGV[4])
redis.call('PEXPIRE', KEYS[1], ARGV[5])
return 1
`)
	result, err := script.Run(ctx, l.rdb, []string{redisKey}, cutoff, l.limit, now.UnixNano(), member, int(l.window.Milliseconds()*2)).Int()
	return err == nil && result == 1
}

func exposureKey(userID int64) string {
	return "feed:exposure:" + strconv.FormatInt(userID, 10)
}

func interestKey(userID int64) string {
	return "feed:interest:" + strconv.FormatInt(userID, 10)
}

var _ biz.FeedRepo = (*RedisFeedRepo)(nil)
var _ biz.FeedRankWeightRepo = (*RedisFeedRepo)(nil)
var _ biz.OfferLimiter = (*RedisOfferLimiter)(nil)
