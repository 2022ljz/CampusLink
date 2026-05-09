package biz

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"campuslink/internal/pkg/event"
)

type FeedUsecase struct {
	feedRepo   FeedRepo
	marketRepo MarketRepo
	pub        EventPublisher
	weights    FeedRankWeightRepo
}

func NewFeedUsecase(feedRepo FeedRepo, marketRepo MarketRepo, pub EventPublisher, weights ...FeedRankWeightRepo) *FeedUsecase {
	var weightRepo FeedRankWeightRepo
	if len(weights) > 0 {
		weightRepo = weights[0]
	}
	return &FeedUsecase{feedRepo: feedRepo, marketRepo: marketRepo, pub: pub, weights: weightRepo}
}

func (uc *FeedUsecase) GetFeed(ctx context.Context, userID int64, campusID string, pageSize int, cursor string) ([]FeedCard, string, error) {
	if pageSize <= 0 || pageSize > 50 {
		pageSize = 20
	}
	weightSource := uc.currentWeights(ctx)
	interest := uc.feedRepo.UserInterest(ctx, userID)
	items, err := uc.marketRepo.ListItems(ctx, ItemFilter{CampusID: campusID, Status: ItemStatusOnline, PageSize: 200})
	if err != nil {
		return nil, "", err
	}
	cards := make([]FeedCard, 0, len(items))
	for _, item := range items {
		if uc.feedRepo.HasExposure(ctx, userID, item.ID) {
			continue
		}
		score := rankItem(item, interest, weightSource.Weights)
		cards = append(cards, FeedCard{
			FeedItemID:  item.ID,
			ContentType: "item",
			BizID:       item.ID,
			Title:       item.Title,
			Summary:     item.Description,
			CategoryID:  item.CategoryID,
			SellerID:    item.SellerID,
			PriceCent:   item.PriceCent,
			RankScore:   score,
			CreatedAt:   item.CreatedAt,
		})
	}
	sort.SliceStable(cards, func(i, j int) bool {
		if cards[i].RankScore == cards[j].RankScore {
			return cards[i].FeedItemID > cards[j].FeedItemID
		}
		return cards[i].RankScore > cards[j].RankScore
	})
	cards = scatterFeed(cards)
	afterScore, afterID, hasCursor := parseFeedCursor(cursor)
	if hasCursor {
		filtered := cards[:0]
		for _, card := range cards {
			if card.RankScore < afterScore || (card.RankScore == afterScore && card.FeedItemID < afterID) {
				filtered = append(filtered, card)
			}
		}
		cards = filtered
	}
	if len(cards) > pageSize {
		cards = cards[:pageSize]
	}
	for _, card := range cards {
		_ = uc.feedRepo.SaveExposure(ctx, userID, card.FeedItemID)
	}
	next := ""
	if len(cards) == pageSize {
		last := cards[len(cards)-1]
		next = fmt.Sprintf("%.6f:%d", last.RankScore, last.FeedItemID)
	}
	return cards, next, nil
}

func (uc *FeedUsecase) ReportBehavior(ctx context.Context, b FeedBehavior) (bool, error) {
	if b.EventID == "" || b.UserID == 0 || b.ItemID == 0 || b.EventType == "" {
		return false, ErrConflict
	}
	b.CreatedAt = time.Now()
	accepted, err := uc.feedRepo.SaveBehavior(ctx, b)
	if err != nil || !accepted {
		return accepted, err
	}
	delta := map[string]float64{"exposure": 0.1, "click": 1, "favorite": 3, "offer": 5, "hide": -2, "report": -5}[b.EventType]
	_ = uc.marketRepo.BumpHotScore(ctx, b.ItemID, delta)
	_ = uc.pub.Publish(ctx, "feed-behavior-events", event.New("FeedBehaviorEvent", b.ItemID, b.UserID, map[string]any{"event_type": b.EventType}))
	return true, nil
}

func (uc *FeedUsecase) RefreshUserInterest(ctx context.Context, userID int64) map[string]float64 {
	return uc.feedRepo.RefreshUserInterest(ctx, userID)
}

func (uc *FeedUsecase) HotItems(ctx context.Context, campusID string, limit int) ([]*Item, error) {
	if limit <= 0 || limit > 50 {
		limit = 20
	}
	return uc.marketRepo.HotItems(ctx, campusID, limit)
}

func (uc *FeedUsecase) currentWeights(ctx context.Context) FeedRankWeightSource {
	defaults := DefaultFeedRankWeights()
	if uc.weights == nil {
		logFeedWeights("default", defaults, "")
		return FeedRankWeightSource{Weights: defaults, Source: "default"}
	}
	source, err := uc.weights.LoadFeedRankWeights(ctx)
	if err != nil {
		logFeedWeights("default", defaults, "load_weights_failed:"+err.Error())
		return FeedRankWeightSource{Weights: defaults, Source: "default"}
	}
	weights := sanitizeWeights(source.Weights)
	if weights.total() <= 0 {
		logFeedWeights("default", defaults, "invalid_weight_total")
		return FeedRankWeightSource{Weights: defaults, Source: "default"}
	}
	if source.Source == "" {
		source.Source = "redis"
	}
	logFeedWeights(source.Source, weights, "")
	return FeedRankWeightSource{Weights: weights, Source: source.Source}
}

func DefaultFeedRankWeights() FeedRankWeights {
	return FeedRankWeights{
		CategoryInterest: 0.25,
		KeywordMatch:     0.00,
		CampusMatch:      0.15,
		HotScore:         0.15,
		SellerCredit:     0.10,
		Freshness:        0.10,
		PriceMatch:       0.05,
	}
}

func sanitizeWeights(in FeedRankWeights) FeedRankWeights {
	if in.CategoryInterest < 0 {
		in.CategoryInterest = 0
	}
	if in.KeywordMatch < 0 {
		in.KeywordMatch = 0
	}
	if in.CampusMatch < 0 {
		in.CampusMatch = 0
	}
	if in.HotScore < 0 {
		in.HotScore = 0
	}
	if in.SellerCredit < 0 {
		in.SellerCredit = 0
	}
	if in.Freshness < 0 {
		in.Freshness = 0
	}
	if in.PriceMatch < 0 {
		in.PriceMatch = 0
	}
	return in
}

func (w FeedRankWeights) total() float64 {
	return w.CategoryInterest + w.KeywordMatch + w.CampusMatch + w.HotScore + w.SellerCredit + w.Freshness + w.PriceMatch
}

func rankItem(item *Item, interest map[string]float64, weights FeedRankWeights) float64 {
	category := interest[item.CategoryID]
	hot := math.Min(item.HotScore/100, 1)
	freshHours := time.Since(item.CreatedAt).Hours()
	freshness := math.Exp(-freshHours / 72)
	price := 0.5
	campus := 1.0
	sellerCredit := 1.0
	keyword := 0.0
	return category*weights.CategoryInterest +
		keyword*weights.KeywordMatch +
		campus*weights.CampusMatch +
		hot*weights.HotScore +
		sellerCredit*weights.SellerCredit +
		freshness*weights.Freshness +
		price*weights.PriceMatch
}

func logFeedWeights(source string, weights FeedRankWeights, warning string) {
	row, _ := json.Marshal(map[string]any{
		"operation": "feed_rank_weights",
		"source":    source,
		"warning":   warning,
		"weights":   weights,
	})
	fmt.Println(string(row))
}

func scatterFeed(cards []FeedCard) []FeedCard {
	if len(cards) < 3 {
		return cards
	}
	out := make([]FeedCard, 0, len(cards))
	pending := append([]FeedCard(nil), cards...)
	for len(pending) > 0 {
		pick := 0
		if len(out) > 0 {
			last := out[len(out)-1]
			for i, card := range pending {
				if card.CategoryID != last.CategoryID && card.SellerID != last.SellerID {
					pick = i
					break
				}
			}
		}
		out = append(out, pending[pick])
		pending = append(pending[:pick], pending[pick+1:]...)
	}
	return out
}

func parseFeedCursor(cursor string) (float64, int64, bool) {
	if cursor == "" {
		return 0, 0, false
	}
	parts := strings.Split(cursor, ":")
	if len(parts) != 2 {
		return 0, 0, false
	}
	score, err1 := strconv.ParseFloat(parts[0], 64)
	id, err2 := strconv.ParseInt(parts[1], 10, 64)
	return score, id, err1 == nil && err2 == nil
}
