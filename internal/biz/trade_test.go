package biz

import "testing"

func TestTransitionTradeAllowsMainFlow(t *testing.T) {
	trade := &Trade{Status: TradeStatusBargaining}
	steps := []TradeStatus{
		TradeStatusWaitingAppointment,
		TradeStatusWaitingConfirm,
		TradeStatusWaitingMeet,
		TradeStatusCompleted,
	}
	for _, next := range steps {
		if err := transitionTrade(trade, next); err != nil {
			t.Fatalf("transition to %s failed: %v", next, err)
		}
	}
	if trade.Status != TradeStatusCompleted {
		t.Fatalf("status = %s, want %s", trade.Status, TradeStatusCompleted)
	}
}

func TestTransitionTradeRejectsInvalidFlow(t *testing.T) {
	trade := &Trade{Status: TradeStatusBargaining}
	if err := transitionTrade(trade, TradeStatusCompleted); err == nil {
		t.Fatal("bargaining -> completed should be rejected")
	}
}

func TestTransitionTradeAllowsNoShowOnlyAfterMeet(t *testing.T) {
	trade := &Trade{Status: TradeStatusWaitingConfirm}
	if err := transitionTrade(trade, TradeStatusBuyerNoShow); err == nil {
		t.Fatal("waiting_confirm -> buyer_no_show should be rejected")
	}
	trade.Status = TradeStatusWaitingMeet
	if err := transitionTrade(trade, TradeStatusBuyerNoShow); err != nil {
		t.Fatalf("waiting_meet -> buyer_no_show failed: %v", err)
	}
}
