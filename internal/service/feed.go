package service

import (
	"context"

	feedv1 "campuslink/api/feed/v1"
	"campuslink/internal/biz"
)

type FeedService struct {
	feedv1.UnimplementedFeedServer
	uc *biz.FeedUsecase
}

func NewFeedService(uc *biz.FeedUsecase) *FeedService {
	return &FeedService{uc: uc}
}

func (s *FeedService) GetFeed(ctx context.Context, req *feedv1.GetFeedRequest) (*feedv1.GetFeedReply, error) {
	if err := requireSameUser(ctx, req.UserId); err != nil {
		return nil, err
	}
	items, next, err := s.uc.GetFeed(ctx, req.UserId, req.CampusId, int(req.PageSize), req.Cursor)
	if err != nil {
		return nil, apiError(err)
	}
	reply := &feedv1.GetFeedReply{NextCursor: next}
	for _, item := range items {
		reply.Items = append(reply.Items, &feedv1.FeedItem{
			FeedItemId:  item.FeedItemID,
			ContentType: item.ContentType,
			BizId:       item.BizID,
			Title:       item.Title,
			Summary:     item.Summary,
			CategoryId:  item.CategoryID,
			SellerId:    item.SellerID,
			PriceCent:   item.PriceCent,
			RankScore:   item.RankScore,
			CreatedAt:   item.CreatedAt.Unix(),
		})
	}
	return reply, nil
}

func (s *FeedService) ReportFeedBehavior(ctx context.Context, req *feedv1.ReportFeedBehaviorRequest) (*feedv1.ReportFeedBehaviorReply, error) {
	if err := requireSameUser(ctx, req.UserId); err != nil {
		return nil, err
	}
	accepted, err := s.uc.ReportBehavior(ctx, biz.FeedBehavior{
		EventID:    req.EventId,
		UserID:     req.UserId,
		FeedItemID: req.FeedItemId,
		ItemID:     req.ItemId,
		EventType:  req.EventType,
	})
	if err != nil {
		return nil, apiError(err)
	}
	return &feedv1.ReportFeedBehaviorReply{Accepted: accepted}, nil
}

func (s *FeedService) RefreshUserInterest(ctx context.Context, req *feedv1.RefreshUserInterestRequest) (*feedv1.RefreshUserInterestReply, error) {
	if err := requireSameUser(ctx, req.UserId); err != nil {
		return nil, err
	}
	return &feedv1.RefreshUserInterestReply{UserId: req.UserId, CategoryScores: s.uc.RefreshUserInterest(ctx, req.UserId)}, nil
}

func (s *FeedService) GetHotItems(ctx context.Context, req *feedv1.GetHotItemsRequest) (*feedv1.GetHotItemsReply, error) {
	items, err := s.uc.HotItems(ctx, req.CampusId, int(req.Limit))
	if err != nil {
		return nil, apiError(err)
	}
	reply := &feedv1.GetHotItemsReply{}
	for _, item := range items {
		reply.Items = append(reply.Items, &feedv1.HotItem{ItemId: item.ID, HotScore: item.HotScore})
	}
	return reply, nil
}
