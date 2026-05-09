package biz

import (
	"context"
	"strconv"
	"time"

	"campuslink/internal/pkg/event"
	"campuslink/internal/pkg/ratelimit"
)

type TradeUsecase struct {
	repo        TradeRepo
	marketRepo  MarketRepo
	accountRepo AccountRepo
	audit       AdminAuditRepo
	pub         EventPublisher
	offers      OfferLimiter
}

type OfferLimiter interface {
	Allow(string) bool
}

func NewTradeUsecase(repo TradeRepo, marketRepo MarketRepo, accountRepo AccountRepo, audit AdminAuditRepo, pub EventPublisher, offers OfferLimiter) *TradeUsecase {
	return &TradeUsecase{repo: repo, marketRepo: marketRepo, accountRepo: accountRepo, audit: audit, pub: pub, offers: offers}
}

var _ OfferLimiter = (*ratelimit.SlidingWindow)(nil)

func (uc *TradeUsecase) CreateOffer(ctx context.Context, requestID string, itemID, buyerID, sellerID, price int64) (*Trade, error) {
	if existed, ok := uc.repo.FindByRequestID(ctx, requestID); ok {
		return existed, nil
	}
	if !uc.offers.Allow(strconv.FormatInt(buyerID, 10)) {
		return nil, ErrRateLimited
	}
	if err := uc.ensureUserActive(ctx, buyerID); err != nil {
		return nil, err
	}
	item, err := uc.marketRepo.UpdateItemStatus(ctx, itemID, ItemStatusReserved, 0)
	if err != nil {
		return nil, err
	}
	if sellerID == 0 {
		sellerID = item.SellerID
	}
	now := time.Now()
	trade := &Trade{
		ItemID:    itemID,
		BuyerID:   buyerID,
		SellerID:  sellerID,
		Status:    TradeStatusBargaining,
		Version:   1,
		Offers:    []Offer{{OperatorID: buyerID, PriceCent: price, CreatedAt: now}},
		CreatedAt: now,
		UpdatedAt: now,
	}
	if err := uc.repo.CreateTrade(ctx, trade, requestID); err != nil {
		return nil, err
	}
	_ = uc.pub.Publish(ctx, "trade-events", event.New("OfferCreatedEvent", trade.ID, buyerID, map[string]any{"item_id": itemID}))
	return trade, nil
}

func (uc *TradeUsecase) CounterOffer(ctx context.Context, requestID string, tradeID, operatorID, price int64) (*Trade, error) {
	return uc.mutate(ctx, requestID, tradeID, func(t *Trade) error {
		if t.Status != TradeStatusBargaining {
			return ErrConflict
		}
		t.Offers = append(t.Offers, Offer{OperatorID: operatorID, PriceCent: price, CreatedAt: time.Now()})
		return nil
	})
}

func (uc *TradeUsecase) AcceptOffer(ctx context.Context, requestID string, tradeID, sellerID int64) (*Trade, error) {
	return uc.mutate(ctx, requestID, tradeID, func(t *Trade) error {
		if t.SellerID != sellerID || t.Status != TradeStatusBargaining || len(t.Offers) == 0 {
			return ErrConflict
		}
		t.AcceptedPriceCent = t.Offers[len(t.Offers)-1].PriceCent
		return transitionTrade(t, TradeStatusWaitingAppointment)
	})
}

func (uc *TradeUsecase) RejectOffer(ctx context.Context, requestID string, tradeID, sellerID int64) (*Trade, error) {
	return uc.mutate(ctx, requestID, tradeID, func(t *Trade) error {
		if t.SellerID != sellerID || t.Status != TradeStatusBargaining {
			return ErrConflict
		}
		return transitionTrade(t, TradeStatusClosed)
	})
}

func (uc *TradeUsecase) CreateAppointment(ctx context.Context, requestID string, tradeID, operatorID int64, location string, meetAt time.Time) (*Trade, error) {
	return uc.mutate(ctx, requestID, tradeID, func(t *Trade) error {
		if t.Status != TradeStatusWaitingAppointment {
			return ErrConflict
		}
		t.Appointment = &Appointment{Location: location, MeetAt: meetAt}
		return transitionTrade(t, TradeStatusWaitingConfirm)
	})
}

func (uc *TradeUsecase) ConfirmAppointment(ctx context.Context, requestID string, tradeID, operatorID int64) (*Trade, error) {
	return uc.mutate(ctx, requestID, tradeID, func(t *Trade) error {
		if t.Status != TradeStatusWaitingConfirm || t.Appointment == nil {
			return ErrConflict
		}
		if operatorID == t.BuyerID {
			t.Appointment.BuyerConfirmed = true
		}
		if operatorID == t.SellerID {
			t.Appointment.SellerConfirmed = true
		}
		if t.Appointment.BuyerConfirmed && t.Appointment.SellerConfirmed {
			return transitionTrade(t, TradeStatusWaitingMeet)
		}
		return nil
	})
}

func (uc *TradeUsecase) CompleteTrade(ctx context.Context, requestID string, tradeID, operatorID int64) (*Trade, error) {
	t, err := uc.mutate(ctx, requestID, tradeID, func(t *Trade) error {
		if t.Status != TradeStatusWaitingMeet {
			return ErrConflict
		}
		return transitionTrade(t, TradeStatusCompleted)
	})
	if err != nil {
		return nil, err
	}
	_, _ = uc.marketRepo.UpdateItemStatus(ctx, t.ItemID, ItemStatusSold, 0)
	_, _ = uc.accountRepo.AdjustCredit(ctx, t.BuyerID, 1, "trade_completed", "trade-buyer-"+strconv.FormatInt(t.ID, 10))
	_, _ = uc.accountRepo.AdjustCredit(ctx, t.SellerID, 1, "trade_completed", "trade-seller-"+strconv.FormatInt(t.ID, 10))
	_ = uc.marketRepo.BumpHotScore(ctx, t.ItemID, 10)
	_ = uc.pub.Publish(ctx, "trade-events", event.New("TradeCompletedEvent", t.ID, operatorID, map[string]any{"item_id": t.ItemID}))
	return t, nil
}

func (uc *TradeUsecase) CancelTrade(ctx context.Context, requestID string, tradeID, operatorID int64, reason string) (*Trade, error) {
	t, err := uc.mutate(ctx, requestID, tradeID, func(t *Trade) error {
		if t.Status != TradeStatusBargaining && t.Status != TradeStatusWaitingAppointment && t.Status != TradeStatusWaitingConfirm {
			return ErrConflict
		}
		return transitionTrade(t, TradeStatusCancelled)
	})
	if err != nil {
		return nil, err
	}
	_, _ = uc.marketRepo.UpdateItemStatus(ctx, t.ItemID, ItemStatusOnline, 0)
	_ = uc.pub.Publish(ctx, "trade-events", event.New("TradeCancelledEvent", t.ID, operatorID, map[string]any{"reason": reason}))
	return t, nil
}

func (uc *TradeUsecase) ReportNoShow(ctx context.Context, requestID string, tradeID, reporterID int64, targetRole string) (*Trade, error) {
	status := TradeStatusBuyerNoShow
	if targetRole == "seller" {
		status = TradeStatusSellerNoShow
	}
	t, err := uc.mutate(ctx, requestID, tradeID, func(t *Trade) error {
		if t.Status != TradeStatusWaitingMeet {
			return ErrConflict
		}
		return transitionTrade(t, status)
	})
	if err != nil {
		return nil, err
	}
	target := t.BuyerID
	if targetRole == "seller" {
		target = t.SellerID
	}
	_, _ = uc.accountRepo.AdjustCredit(ctx, target, -5, "no_show", "trade-noshow-"+strconv.FormatInt(t.ID, 10))
	_ = uc.pub.Publish(ctx, "trade-events", event.New("NoShowEvent", t.ID, reporterID, map[string]any{"target_role": targetRole}))
	return t, nil
}

func (uc *TradeUsecase) GetTrade(ctx context.Context, tradeID int64) (*Trade, error) {
	return uc.repo.FindTrade(ctx, tradeID)
}

func (uc *TradeUsecase) AdminCloseTrade(ctx context.Context, requestID string, tradeID, adminID int64, reason string) (*Trade, error) {
	if existed, ok := uc.repo.FindByRequestID(ctx, requestID); ok {
		return existed, nil
	}
	trade, err := uc.repo.FindTrade(ctx, tradeID)
	if err != nil {
		return nil, err
	}
	if trade.Status == TradeStatusCompleted || trade.Status == TradeStatusClosed || trade.Status == TradeStatusCancelled {
		return nil, ErrConflict
	}
	expected := trade.Version
	trade.Status = TradeStatusClosed
	trade.UpdatedAt = time.Now()
	if err := uc.repo.SaveTradeByAdmin(ctx, trade, expected, requestID, adminID); err != nil {
		return nil, err
	}
	_, _ = uc.marketRepo.UpdateItemStatus(ctx, trade.ItemID, ItemStatusOnline, 0)
	uc.recordAdmin(ctx, adminID, "close_trade", "trade", tradeID, reason)
	_ = uc.pub.Publish(ctx, "trade-events", event.New("TradeClosedEvent", trade.ID, adminID, map[string]any{"reason": reason}))
	return trade, nil
}

func (uc *TradeUsecase) AdminListTradeLogs(ctx context.Context, tradeID int64) ([]TradeStatusLog, error) {
	return uc.repo.ListTradeStatusLogs(ctx, tradeID)
}

func (uc *TradeUsecase) mutate(ctx context.Context, requestID string, tradeID int64, fn func(*Trade) error) (*Trade, error) {
	if existed, ok := uc.repo.FindByRequestID(ctx, requestID); ok {
		return existed, nil
	}
	trade, err := uc.repo.FindTrade(ctx, tradeID)
	if err != nil {
		return nil, err
	}
	expected := trade.Version
	if err := fn(trade); err != nil {
		return nil, err
	}
	trade.UpdatedAt = time.Now()
	if err := uc.repo.SaveTrade(ctx, trade, expected, requestID); err != nil {
		return nil, err
	}
	return trade, nil
}

func transitionTrade(t *Trade, next TradeStatus) error {
	allowed := map[TradeStatus][]TradeStatus{
		TradeStatusBargaining:         {TradeStatusWaitingAppointment, TradeStatusCancelled, TradeStatusClosed},
		TradeStatusWaitingAppointment: {TradeStatusWaitingConfirm, TradeStatusCancelled},
		TradeStatusWaitingConfirm:     {TradeStatusWaitingMeet, TradeStatusCancelled},
		TradeStatusWaitingMeet:        {TradeStatusCompleted, TradeStatusBuyerNoShow, TradeStatusSellerNoShow},
	}
	for _, candidate := range allowed[t.Status] {
		if candidate == next {
			t.Status = next
			return nil
		}
	}
	return ErrConflict
}

func (uc *TradeUsecase) ensureUserActive(ctx context.Context, userID int64) error {
	if uc.accountRepo == nil {
		return nil
	}
	user, err := uc.accountRepo.FindUserByID(ctx, userID)
	if err != nil {
		return err
	}
	if user.RiskStatus == "restricted" {
		return ErrConflict
	}
	return nil
}

func (uc *TradeUsecase) recordAdmin(ctx context.Context, adminID int64, operation, targetType string, targetID int64, reason string) {
	if uc.audit == nil {
		return
	}
	_ = uc.audit.RecordAdminOperation(ctx, AdminOperationLog{
		AdminID:    adminID,
		Operation:  operation,
		TargetType: targetType,
		TargetID:   targetID,
		Reason:     reason,
		CreatedAt:  time.Now(),
	})
}
