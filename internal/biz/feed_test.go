package biz

import (
	"context"
	"errors"
	"testing"
	"time"
)

type fakeWeightRepo struct {
	source FeedRankWeightSource
	err    error
}

func (f fakeWeightRepo) LoadFeedRankWeights(context.Context) (FeedRankWeightSource, error) {
	return f.source, f.err
}

func TestDefaultFeedRankWeightsUsable(t *testing.T) {
	weights := DefaultFeedRankWeights()
	if weights.total() <= 0 {
		t.Fatal("default weights should have positive total")
	}
	item := &Item{CategoryID: "book", HotScore: 50, CreatedAt: time.Now()}
	score := rankItem(item, map[string]float64{"book": 2}, weights)
	if score <= 0 {
		t.Fatalf("score = %f, want positive", score)
	}
}

func TestRedisWeightOverride(t *testing.T) {
	uc := NewFeedUsecase(nil, nil, nil, fakeWeightRepo{source: FeedRankWeightSource{
		Source: "redis",
		Weights: FeedRankWeights{
			CategoryInterest: 1,
			CampusMatch:      1,
		},
	}})
	source := uc.currentWeights(context.Background())
	if source.Source != "redis" {
		t.Fatalf("source = %s, want redis", source.Source)
	}
	if source.Weights.CategoryInterest != 1 || source.Weights.CampusMatch != 1 {
		t.Fatalf("weights = %+v", source.Weights)
	}
}

func TestWeightLoadFailureFallsBackToDefault(t *testing.T) {
	uc := NewFeedUsecase(nil, nil, nil, fakeWeightRepo{err: errors.New("redis down")})
	source := uc.currentWeights(context.Background())
	if source.Source != "default" {
		t.Fatalf("source = %s, want default", source.Source)
	}
	if source.Weights != DefaultFeedRankWeights() {
		t.Fatalf("weights = %+v", source.Weights)
	}
}

func TestInvalidNegativeWeightsDoNotBreakRanking(t *testing.T) {
	weights := sanitizeWeights(FeedRankWeights{CategoryInterest: -1, HotScore: 1})
	if weights.CategoryInterest < 0 {
		t.Fatalf("negative weight was not sanitized: %+v", weights)
	}
	item := &Item{CategoryID: "book", HotScore: 100, CreatedAt: time.Now()}
	if score := rankItem(item, map[string]float64{"book": 10}, weights); score < 0 {
		t.Fatalf("score = %f, want non-negative", score)
	}
}
