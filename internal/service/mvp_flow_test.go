package service

import (
	"context"
	"testing"
	"time"

	accountv1 "campuslink/api/account/v1"
	feedv1 "campuslink/api/feed/v1"
	marketv1 "campuslink/api/market/v1"
	tradev1 "campuslink/api/trade/v1"
	"campuslink/internal/biz"
	"campuslink/internal/conf"
	"campuslink/internal/data"
	"campuslink/internal/pkg/auth"
	"campuslink/internal/pkg/ratelimit"
)

func TestMemoryMVPFlow(t *testing.T) {
	ctx := context.Background()
	mem := data.NewMemoryData()
	authManager := auth.NewManager("test-secret")
	authCfg := conf.Auth{AccessTokenTTL: time.Hour, RefreshTokenTTL: 24 * time.Hour}
	accountUC := biz.NewAccountUsecase(mem, mem, authManager, authCfg, mem)
	marketUC := biz.NewMarketUsecase(mem, mem, mem, mem)
	feedUC := biz.NewFeedUsecase(mem, mem, mem)
	tradeUC := biz.NewTradeUsecase(mem, mem, mem, mem, mem, ratelimit.NewSlidingWindow(100, time.Minute))

	accountSvc := NewAccountService(accountUC)
	marketSvc := NewMarketService(marketUC)
	feedSvc := NewFeedService(feedUC)
	tradeSvc := NewTradeService(tradeUC)

	seller, err := accountSvc.Register(ctx, &accountv1.RegisterRequest{
		Email: "seller@campus.test", Password: "123456", Nickname: "seller", CampusId: "campus-a",
	})
	if err != nil {
		t.Fatalf("register seller: %v", err)
	}
	buyer, err := accountSvc.Register(ctx, &accountv1.RegisterRequest{
		Email: "buyer@campus.test", Password: "123456", Nickname: "buyer", CampusId: "campus-a",
	})
	if err != nil {
		t.Fatalf("register buyer: %v", err)
	}

	item, err := marketSvc.CreateItem(ctx, &marketv1.CreateItemRequest{
		SellerId:    seller.UserId,
		CampusId:    "campus-a",
		CategoryId:  "digital",
		Title:       "keyboard",
		Description: "mechanical keyboard",
		PriceCent:   12900,
		Tags:        []string{"keyboard", "digital"},
	})
	if err != nil {
		t.Fatalf("create item: %v", err)
	}

	report, err := marketSvc.CreateReport(ctx, &marketv1.CreateReportRequest{
		RequestId:  "report-001",
		ReporterId: buyer.UserId,
		TargetType: "item",
		TargetId:   item.ItemId,
		Reason:     "spam listing",
	})
	if err != nil {
		t.Fatalf("create report: %v", err)
	}
	if report.Status != "pending" {
		t.Fatalf("report status = %s, want pending", report.Status)
	}
	sameReport, err := marketSvc.CreateReport(ctx, &marketv1.CreateReportRequest{
		RequestId:  "report-001",
		ReporterId: buyer.UserId,
		TargetType: "item",
		TargetId:   item.ItemId,
		Reason:     "spam listing",
	})
	if err != nil {
		t.Fatalf("create idempotent report: %v", err)
	}
	if sameReport.ReportId != report.ReportId {
		t.Fatalf("idempotent report id = %d, want %d", sameReport.ReportId, report.ReportId)
	}
	reportList, err := marketSvc.AdminListReports(ctx, &marketv1.AdminListReportsRequest{Status: "pending", PageSize: 10})
	if err != nil {
		t.Fatalf("admin list reports: %v", err)
	}
	if len(reportList.Reports) != 1 || reportList.Reports[0].ReportId != report.ReportId {
		t.Fatalf("reports = %+v, want report %d", reportList.Reports, report.ReportId)
	}
	handledReport, err := marketSvc.AdminHandleReport(ctx, &marketv1.AdminHandleReportRequest{
		ReportId: report.ReportId,
		AdminId:  999,
		Status:   "handled",
		Note:     "verified",
	})
	if err != nil {
		t.Fatalf("admin handle report: %v", err)
	}
	if handledReport.Status != "handled" || handledReport.HandlerId != 999 {
		t.Fatalf("handled report = %+v", handledReport)
	}

	feed, err := feedSvc.GetFeed(ctx, &feedv1.GetFeedRequest{UserId: buyer.UserId, CampusId: "campus-a", PageSize: 10})
	if err != nil {
		t.Fatalf("get feed: %v", err)
	}
	if len(feed.Items) == 0 || feed.Items[0].BizId != item.ItemId {
		t.Fatalf("feed items = %+v, want item %d", feed.Items, item.ItemId)
	}
	if _, err := feedSvc.ReportFeedBehavior(ctx, &feedv1.ReportFeedBehaviorRequest{
		EventId: "behavior-001", UserId: buyer.UserId, FeedItemId: item.ItemId, ItemId: item.ItemId, EventType: "click",
	}); err != nil {
		t.Fatalf("report behavior: %v", err)
	}

	trade, err := tradeSvc.CreateOffer(ctx, &tradev1.CreateOfferRequest{
		RequestId: "offer-001", ItemId: item.ItemId, BuyerId: buyer.UserId, SellerId: seller.UserId, OfferPriceCent: 10900,
	})
	if err != nil {
		t.Fatalf("create offer: %v", err)
	}
	trade, err = tradeSvc.AcceptOffer(ctx, &tradev1.AcceptOfferRequest{RequestId: "accept-001", TradeId: trade.TradeId, SellerId: seller.UserId})
	if err != nil {
		t.Fatalf("accept offer: %v", err)
	}
	trade, err = tradeSvc.CreateAppointment(ctx, &tradev1.CreateAppointmentRequest{
		RequestId: "appointment-001", TradeId: trade.TradeId, OperatorId: seller.UserId, Location: "gate", MeetAt: time.Now().Add(time.Hour).Unix(),
	})
	if err != nil {
		t.Fatalf("create appointment: %v", err)
	}
	if _, err := tradeSvc.ConfirmAppointment(ctx, &tradev1.ConfirmAppointmentRequest{RequestId: "confirm-buyer-001", TradeId: trade.TradeId, OperatorId: buyer.UserId}); err != nil {
		t.Fatalf("confirm buyer: %v", err)
	}
	trade, err = tradeSvc.ConfirmAppointment(ctx, &tradev1.ConfirmAppointmentRequest{RequestId: "confirm-seller-001", TradeId: trade.TradeId, OperatorId: seller.UserId})
	if err != nil {
		t.Fatalf("confirm seller: %v", err)
	}
	trade, err = tradeSvc.CompleteTrade(ctx, &tradev1.CompleteTradeRequest{RequestId: "complete-001", TradeId: trade.TradeId, OperatorId: buyer.UserId})
	if err != nil {
		t.Fatalf("complete trade: %v", err)
	}
	if trade.Status != tradev1.TradeStatus_TRADE_STATUS_COMPLETED {
		t.Fatalf("trade status = %s, want completed", trade.Status)
	}

	credit, err := accountSvc.GetCreditScore(ctx, &accountv1.GetCreditScoreRequest{UserId: buyer.UserId})
	if err != nil {
		t.Fatalf("get buyer credit: %v", err)
	}
	if credit.Score <= 100 {
		t.Fatalf("buyer credit = %d, want > 100", credit.Score)
	}
}
