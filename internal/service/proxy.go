package service

import (
	"context"

	accountv1 "campuslink/api/account/v1"
	feedv1 "campuslink/api/feed/v1"
	marketv1 "campuslink/api/market/v1"
	tradev1 "campuslink/api/trade/v1"
	"campuslink/internal/pkg/trace"

	"github.com/go-kratos/kratos/v2/transport"
	"google.golang.org/grpc/metadata"
)

type AccountProxy struct {
	accountv1.UnimplementedAccountServer
	client accountv1.AccountClient
}

func NewAccountProxy(client accountv1.AccountClient) *AccountProxy {
	return &AccountProxy{client: client}
}

func (p *AccountProxy) Register(ctx context.Context, req *accountv1.RegisterRequest) (*accountv1.AuthReply, error) {
	return p.client.Register(proxyContext(ctx), req)
}
func (p *AccountProxy) Login(ctx context.Context, req *accountv1.LoginRequest) (*accountv1.AuthReply, error) {
	return p.client.Login(proxyContext(ctx), req)
}
func (p *AccountProxy) GetProfile(ctx context.Context, req *accountv1.GetProfileRequest) (*accountv1.ProfileReply, error) {
	return p.client.GetProfile(proxyContext(ctx), req)
}
func (p *AccountProxy) UpdateProfile(ctx context.Context, req *accountv1.UpdateProfileRequest) (*accountv1.ProfileReply, error) {
	return p.client.UpdateProfile(proxyContext(ctx), req)
}
func (p *AccountProxy) GetCreditScore(ctx context.Context, req *accountv1.GetCreditScoreRequest) (*accountv1.CreditScoreReply, error) {
	return p.client.GetCreditScore(proxyContext(ctx), req)
}
func (p *AccountProxy) AdjustCreditScore(ctx context.Context, req *accountv1.AdjustCreditScoreRequest) (*accountv1.CreditScoreReply, error) {
	return p.client.AdjustCreditScore(proxyContext(ctx), req)
}
func (p *AccountProxy) GetUserRiskStatus(ctx context.Context, req *accountv1.GetUserRiskStatusRequest) (*accountv1.RiskStatusReply, error) {
	return p.client.GetUserRiskStatus(proxyContext(ctx), req)
}
func (p *AccountProxy) AdminGetUserRiskStatus(ctx context.Context, req *accountv1.GetUserRiskStatusRequest) (*accountv1.RiskStatusReply, error) {
	return p.client.AdminGetUserRiskStatus(proxyContext(ctx), req)
}
func (p *AccountProxy) AdminRestrictUser(ctx context.Context, req *accountv1.AdminUserRiskRequest) (*accountv1.RiskStatusReply, error) {
	return p.client.AdminRestrictUser(proxyContext(ctx), req)
}
func (p *AccountProxy) AdminRestoreUser(ctx context.Context, req *accountv1.AdminUserRiskRequest) (*accountv1.RiskStatusReply, error) {
	return p.client.AdminRestoreUser(proxyContext(ctx), req)
}
func (p *AccountProxy) AdminAdjustCreditScore(ctx context.Context, req *accountv1.AdminAdjustCreditScoreRequest) (*accountv1.CreditScoreReply, error) {
	return p.client.AdminAdjustCreditScore(proxyContext(ctx), req)
}

type MarketProxy struct {
	marketv1.UnimplementedMarketServer
	client marketv1.MarketClient
}

func NewMarketProxy(client marketv1.MarketClient) *MarketProxy {
	return &MarketProxy{client: client}
}

func (p *MarketProxy) CreateItem(ctx context.Context, req *marketv1.CreateItemRequest) (*marketv1.ItemReply, error) {
	return p.client.CreateItem(proxyContext(ctx), req)
}
func (p *MarketProxy) UpdateItem(ctx context.Context, req *marketv1.UpdateItemRequest) (*marketv1.ItemReply, error) {
	return p.client.UpdateItem(proxyContext(ctx), req)
}
func (p *MarketProxy) GetItem(ctx context.Context, req *marketv1.GetItemRequest) (*marketv1.ItemReply, error) {
	return p.client.GetItem(proxyContext(ctx), req)
}
func (p *MarketProxy) ListItems(ctx context.Context, req *marketv1.ListItemsRequest) (*marketv1.ListItemsReply, error) {
	return p.client.ListItems(proxyContext(ctx), req)
}
func (p *MarketProxy) OffShelfItem(ctx context.Context, req *marketv1.OffShelfItemRequest) (*marketv1.ItemReply, error) {
	return p.client.OffShelfItem(proxyContext(ctx), req)
}
func (p *MarketProxy) CreatePurchaseRequest(ctx context.Context, req *marketv1.CreatePurchaseRequestRequest) (*marketv1.PurchaseRequestReply, error) {
	return p.client.CreatePurchaseRequest(proxyContext(ctx), req)
}
func (p *MarketProxy) CreateReport(ctx context.Context, req *marketv1.CreateReportRequest) (*marketv1.AdminReportReply, error) {
	return p.client.CreateReport(proxyContext(ctx), req)
}
func (p *MarketProxy) SearchItems(ctx context.Context, req *marketv1.SearchItemsRequest) (*marketv1.ListItemsReply, error) {
	return p.client.SearchItems(proxyContext(ctx), req)
}
func (p *MarketProxy) MatchPurchaseRequest(ctx context.Context, req *marketv1.MatchPurchaseRequestRequest) (*marketv1.ListItemsReply, error) {
	return p.client.MatchPurchaseRequest(proxyContext(ctx), req)
}
func (p *MarketProxy) AdminListItems(ctx context.Context, req *marketv1.AdminListItemsRequest) (*marketv1.ListItemsReply, error) {
	return p.client.AdminListItems(proxyContext(ctx), req)
}
func (p *MarketProxy) AdminGetItem(ctx context.Context, req *marketv1.GetItemRequest) (*marketv1.ItemReply, error) {
	return p.client.AdminGetItem(proxyContext(ctx), req)
}
func (p *MarketProxy) AdminForceOffShelf(ctx context.Context, req *marketv1.AdminForceOffShelfRequest) (*marketv1.ItemReply, error) {
	return p.client.AdminForceOffShelf(proxyContext(ctx), req)
}
func (p *MarketProxy) AdminListItemLogs(ctx context.Context, req *marketv1.AdminListItemLogsRequest) (*marketv1.AdminListItemLogsReply, error) {
	return p.client.AdminListItemLogs(proxyContext(ctx), req)
}
func (p *MarketProxy) AdminListReports(ctx context.Context, req *marketv1.AdminListReportsRequest) (*marketv1.AdminListReportsReply, error) {
	return p.client.AdminListReports(proxyContext(ctx), req)
}
func (p *MarketProxy) AdminHandleReport(ctx context.Context, req *marketv1.AdminHandleReportRequest) (*marketv1.AdminReportReply, error) {
	return p.client.AdminHandleReport(proxyContext(ctx), req)
}

type FeedProxy struct {
	feedv1.UnimplementedFeedServer
	client feedv1.FeedClient
}

func NewFeedProxy(client feedv1.FeedClient) *FeedProxy {
	return &FeedProxy{client: client}
}

func (p *FeedProxy) GetFeed(ctx context.Context, req *feedv1.GetFeedRequest) (*feedv1.GetFeedReply, error) {
	return p.client.GetFeed(proxyContext(ctx), req)
}
func (p *FeedProxy) ReportFeedBehavior(ctx context.Context, req *feedv1.ReportFeedBehaviorRequest) (*feedv1.ReportFeedBehaviorReply, error) {
	return p.client.ReportFeedBehavior(proxyContext(ctx), req)
}
func (p *FeedProxy) RefreshUserInterest(ctx context.Context, req *feedv1.RefreshUserInterestRequest) (*feedv1.RefreshUserInterestReply, error) {
	return p.client.RefreshUserInterest(proxyContext(ctx), req)
}
func (p *FeedProxy) GetHotItems(ctx context.Context, req *feedv1.GetHotItemsRequest) (*feedv1.GetHotItemsReply, error) {
	return p.client.GetHotItems(proxyContext(ctx), req)
}

type TradeProxy struct {
	tradev1.UnimplementedTradeServer
	client tradev1.TradeClient
}

func NewTradeProxy(client tradev1.TradeClient) *TradeProxy {
	return &TradeProxy{client: client}
}

func (p *TradeProxy) CreateOffer(ctx context.Context, req *tradev1.CreateOfferRequest) (*tradev1.TradeReply, error) {
	return p.client.CreateOffer(proxyContext(ctx), req)
}
func (p *TradeProxy) CounterOffer(ctx context.Context, req *tradev1.CounterOfferRequest) (*tradev1.TradeReply, error) {
	return p.client.CounterOffer(proxyContext(ctx), req)
}
func (p *TradeProxy) AcceptOffer(ctx context.Context, req *tradev1.AcceptOfferRequest) (*tradev1.TradeReply, error) {
	return p.client.AcceptOffer(proxyContext(ctx), req)
}
func (p *TradeProxy) RejectOffer(ctx context.Context, req *tradev1.RejectOfferRequest) (*tradev1.TradeReply, error) {
	return p.client.RejectOffer(proxyContext(ctx), req)
}
func (p *TradeProxy) CreateAppointment(ctx context.Context, req *tradev1.CreateAppointmentRequest) (*tradev1.TradeReply, error) {
	return p.client.CreateAppointment(proxyContext(ctx), req)
}
func (p *TradeProxy) ConfirmAppointment(ctx context.Context, req *tradev1.ConfirmAppointmentRequest) (*tradev1.TradeReply, error) {
	return p.client.ConfirmAppointment(proxyContext(ctx), req)
}
func (p *TradeProxy) CompleteTrade(ctx context.Context, req *tradev1.CompleteTradeRequest) (*tradev1.TradeReply, error) {
	return p.client.CompleteTrade(proxyContext(ctx), req)
}
func (p *TradeProxy) CancelTrade(ctx context.Context, req *tradev1.CancelTradeRequest) (*tradev1.TradeReply, error) {
	return p.client.CancelTrade(proxyContext(ctx), req)
}
func (p *TradeProxy) ReportNoShow(ctx context.Context, req *tradev1.ReportNoShowRequest) (*tradev1.TradeReply, error) {
	return p.client.ReportNoShow(proxyContext(ctx), req)
}
func (p *TradeProxy) GetTrade(ctx context.Context, req *tradev1.GetTradeRequest) (*tradev1.TradeReply, error) {
	return p.client.GetTrade(proxyContext(ctx), req)
}
func (p *TradeProxy) AdminGetTrade(ctx context.Context, req *tradev1.GetTradeRequest) (*tradev1.TradeReply, error) {
	return p.client.AdminGetTrade(proxyContext(ctx), req)
}
func (p *TradeProxy) AdminListTradeLogs(ctx context.Context, req *tradev1.AdminListTradeLogsRequest) (*tradev1.AdminListTradeLogsReply, error) {
	return p.client.AdminListTradeLogs(proxyContext(ctx), req)
}
func (p *TradeProxy) AdminCloseTrade(ctx context.Context, req *tradev1.AdminCloseTradeRequest) (*tradev1.TradeReply, error) {
	return p.client.AdminCloseTrade(proxyContext(ctx), req)
}

func proxyContext(ctx context.Context) context.Context {
	pairs := make([]string, 0, 4)
	if tr, ok := transport.FromServerContext(ctx); ok {
		if token := tr.RequestHeader().Get("authorization"); token != "" {
			pairs = append(pairs, "authorization", token)
		} else if token := tr.RequestHeader().Get("Authorization"); token != "" {
			pairs = append(pairs, "authorization", token)
		}
	}
	if traceID := trace.FromContext(ctx); traceID != "" {
		pairs = append(pairs, trace.Header, traceID)
	}
	if len(pairs) == 0 {
		return ctx
	}
	return metadata.AppendToOutgoingContext(ctx, pairs...)
}
