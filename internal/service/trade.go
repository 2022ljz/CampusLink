package service

import (
	"context"
	"time"

	tradev1 "campuslink/api/trade/v1"
	"campuslink/internal/biz"
)

type TradeService struct {
	tradev1.UnimplementedTradeServer
	uc *biz.TradeUsecase
}

func NewTradeService(uc *biz.TradeUsecase) *TradeService {
	return &TradeService{uc: uc}
}

func (s *TradeService) CreateOffer(ctx context.Context, req *tradev1.CreateOfferRequest) (*tradev1.TradeReply, error) {
	if err := requireSameUser(ctx, req.BuyerId); err != nil {
		return nil, err
	}
	trade, err := s.uc.CreateOffer(ctx, req.RequestId, req.ItemId, req.BuyerId, req.SellerId, req.OfferPriceCent)
	if err != nil {
		return nil, apiError(err)
	}
	return tradeReply(trade), nil
}

func (s *TradeService) CounterOffer(ctx context.Context, req *tradev1.CounterOfferRequest) (*tradev1.TradeReply, error) {
	if err := requireSameUser(ctx, req.OperatorId); err != nil {
		return nil, err
	}
	trade, err := s.uc.CounterOffer(ctx, req.RequestId, req.TradeId, req.OperatorId, req.OfferPriceCent)
	if err != nil {
		return nil, apiError(err)
	}
	return tradeReply(trade), nil
}

func (s *TradeService) AcceptOffer(ctx context.Context, req *tradev1.AcceptOfferRequest) (*tradev1.TradeReply, error) {
	if err := requireSameUser(ctx, req.SellerId); err != nil {
		return nil, err
	}
	trade, err := s.uc.AcceptOffer(ctx, req.RequestId, req.TradeId, req.SellerId)
	if err != nil {
		return nil, apiError(err)
	}
	return tradeReply(trade), nil
}

func (s *TradeService) RejectOffer(ctx context.Context, req *tradev1.RejectOfferRequest) (*tradev1.TradeReply, error) {
	if err := requireSameUser(ctx, req.SellerId); err != nil {
		return nil, err
	}
	trade, err := s.uc.RejectOffer(ctx, req.RequestId, req.TradeId, req.SellerId)
	if err != nil {
		return nil, apiError(err)
	}
	return tradeReply(trade), nil
}

func (s *TradeService) CreateAppointment(ctx context.Context, req *tradev1.CreateAppointmentRequest) (*tradev1.TradeReply, error) {
	if err := requireSameUser(ctx, req.OperatorId); err != nil {
		return nil, err
	}
	meetAt := time.Unix(req.MeetAt, 0)
	trade, err := s.uc.CreateAppointment(ctx, req.RequestId, req.TradeId, req.OperatorId, req.Location, meetAt)
	if err != nil {
		return nil, apiError(err)
	}
	return tradeReply(trade), nil
}

func (s *TradeService) ConfirmAppointment(ctx context.Context, req *tradev1.ConfirmAppointmentRequest) (*tradev1.TradeReply, error) {
	if err := requireSameUser(ctx, req.OperatorId); err != nil {
		return nil, err
	}
	trade, err := s.uc.ConfirmAppointment(ctx, req.RequestId, req.TradeId, req.OperatorId)
	if err != nil {
		return nil, apiError(err)
	}
	return tradeReply(trade), nil
}

func (s *TradeService) CompleteTrade(ctx context.Context, req *tradev1.CompleteTradeRequest) (*tradev1.TradeReply, error) {
	if err := requireSameUser(ctx, req.OperatorId); err != nil {
		return nil, err
	}
	trade, err := s.uc.CompleteTrade(ctx, req.RequestId, req.TradeId, req.OperatorId)
	if err != nil {
		return nil, apiError(err)
	}
	return tradeReply(trade), nil
}

func (s *TradeService) CancelTrade(ctx context.Context, req *tradev1.CancelTradeRequest) (*tradev1.TradeReply, error) {
	if err := requireSameUser(ctx, req.OperatorId); err != nil {
		return nil, err
	}
	trade, err := s.uc.CancelTrade(ctx, req.RequestId, req.TradeId, req.OperatorId, req.Reason)
	if err != nil {
		return nil, apiError(err)
	}
	return tradeReply(trade), nil
}

func (s *TradeService) ReportNoShow(ctx context.Context, req *tradev1.ReportNoShowRequest) (*tradev1.TradeReply, error) {
	if err := requireSameUser(ctx, req.ReporterId); err != nil {
		return nil, err
	}
	trade, err := s.uc.ReportNoShow(ctx, req.RequestId, req.TradeId, req.ReporterId, req.TargetRole)
	if err != nil {
		return nil, apiError(err)
	}
	return tradeReply(trade), nil
}

func (s *TradeService) GetTrade(ctx context.Context, req *tradev1.GetTradeRequest) (*tradev1.TradeReply, error) {
	trade, err := s.uc.GetTrade(ctx, req.TradeId)
	if err != nil {
		return nil, apiError(err)
	}
	return tradeReply(trade), nil
}

func (s *TradeService) AdminGetTrade(ctx context.Context, req *tradev1.GetTradeRequest) (*tradev1.TradeReply, error) {
	return s.GetTrade(ctx, req)
}

func (s *TradeService) AdminListTradeLogs(ctx context.Context, req *tradev1.AdminListTradeLogsRequest) (*tradev1.AdminListTradeLogsReply, error) {
	logs, err := s.uc.AdminListTradeLogs(ctx, req.TradeId)
	if err != nil {
		return nil, apiError(err)
	}
	reply := &tradev1.AdminListTradeLogsReply{Logs: make([]*tradev1.AdminTradeStatusLog, 0, len(logs))}
	for _, l := range logs {
		reply.Logs = append(reply.Logs, &tradev1.AdminTradeStatusLog{
			LogId:      l.ID,
			TradeId:    l.TradeID,
			FromStatus: string(l.FromStatus),
			ToStatus:   string(l.ToStatus),
			OperatorId: l.OperatorID,
			CreatedAt:  l.CreatedAt.Unix(),
		})
	}
	return reply, nil
}

func (s *TradeService) AdminCloseTrade(ctx context.Context, req *tradev1.AdminCloseTradeRequest) (*tradev1.TradeReply, error) {
	trade, err := s.uc.AdminCloseTrade(ctx, req.RequestId, req.TradeId, adminID(ctx, req.AdminId), req.Reason)
	if err != nil {
		return nil, apiError(err)
	}
	return tradeReply(trade), nil
}

func tradeReply(trade *biz.Trade) *tradev1.TradeReply {
	reply := &tradev1.TradeReply{
		TradeId:           trade.ID,
		ItemId:            trade.ItemID,
		BuyerId:           trade.BuyerID,
		SellerId:          trade.SellerID,
		Status:            tradeStatusToProto(trade.Status),
		AcceptedPriceCent: trade.AcceptedPriceCent,
		Version:           trade.Version,
		CreatedAt:         trade.CreatedAt.Unix(),
		UpdatedAt:         trade.UpdatedAt.Unix(),
	}
	for _, offer := range trade.Offers {
		reply.Offers = append(reply.Offers, &tradev1.OfferRecord{
			OfferId:    offer.ID,
			OperatorId: offer.OperatorID,
			PriceCent:  offer.PriceCent,
			CreatedAt:  offer.CreatedAt.Unix(),
		})
	}
	if trade.Appointment != nil {
		reply.Appointment = &tradev1.Appointment{
			Location:        trade.Appointment.Location,
			MeetAt:          trade.Appointment.MeetAt.Unix(),
			BuyerConfirmed:  trade.Appointment.BuyerConfirmed,
			SellerConfirmed: trade.Appointment.SellerConfirmed,
		}
	}
	return reply
}

func tradeStatusToProto(status biz.TradeStatus) tradev1.TradeStatus {
	switch status {
	case biz.TradeStatusWaitingAppointment:
		return tradev1.TradeStatus_TRADE_STATUS_WAITING_APPOINTMENT
	case biz.TradeStatusWaitingConfirm:
		return tradev1.TradeStatus_TRADE_STATUS_WAITING_CONFIRM
	case biz.TradeStatusWaitingMeet:
		return tradev1.TradeStatus_TRADE_STATUS_WAITING_MEET
	case biz.TradeStatusCompleted:
		return tradev1.TradeStatus_TRADE_STATUS_COMPLETED
	case biz.TradeStatusCancelled:
		return tradev1.TradeStatus_TRADE_STATUS_CANCELLED
	case biz.TradeStatusBuyerNoShow:
		return tradev1.TradeStatus_TRADE_STATUS_BUYER_NO_SHOW
	case biz.TradeStatusSellerNoShow:
		return tradev1.TradeStatus_TRADE_STATUS_SELLER_NO_SHOW
	case biz.TradeStatusClosed:
		return tradev1.TradeStatus_TRADE_STATUS_CLOSED
	default:
		return tradev1.TradeStatus_TRADE_STATUS_BARGAINING
	}
}
