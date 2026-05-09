package service

import (
	"context"
	"strconv"

	marketv1 "campuslink/api/market/v1"
	"campuslink/internal/biz"
)

type MarketService struct {
	marketv1.UnimplementedMarketServer
	uc *biz.MarketUsecase
}

func NewMarketService(uc *biz.MarketUsecase) *MarketService {
	return &MarketService{uc: uc}
}

func (s *MarketService) CreateItem(ctx context.Context, req *marketv1.CreateItemRequest) (*marketv1.ItemReply, error) {
	if err := requireSameUser(ctx, req.SellerId); err != nil {
		return nil, err
	}
	item, err := s.uc.CreateItem(ctx, &biz.Item{
		SellerID:    req.SellerId,
		CampusID:    req.CampusId,
		CategoryID:  req.CategoryId,
		Title:       req.Title,
		Description: req.Description,
		PriceCent:   req.PriceCent,
		ImageURLs:   req.ImageUrls,
		Tags:        req.Tags,
	})
	if err != nil {
		return nil, apiError(err)
	}
	return itemReply(item), nil
}

func (s *MarketService) UpdateItem(ctx context.Context, req *marketv1.UpdateItemRequest) (*marketv1.ItemReply, error) {
	if err := requireSameUser(ctx, req.SellerId); err != nil {
		return nil, err
	}
	item, err := s.uc.UpdateItem(ctx, &biz.Item{
		ID:          req.ItemId,
		SellerID:    req.SellerId,
		Title:       req.Title,
		Description: req.Description,
		PriceCent:   req.PriceCent,
		ImageURLs:   req.ImageUrls,
		Tags:        req.Tags,
	}, req.Version)
	if err != nil {
		return nil, apiError(err)
	}
	return itemReply(item), nil
}

func (s *MarketService) GetItem(ctx context.Context, req *marketv1.GetItemRequest) (*marketv1.ItemReply, error) {
	item, err := s.uc.GetItem(ctx, req.ItemId)
	if err != nil {
		return nil, apiError(err)
	}
	return itemReply(item), nil
}

func (s *MarketService) ListItems(ctx context.Context, req *marketv1.ListItemsRequest) (*marketv1.ListItemsReply, error) {
	items, err := s.uc.ListItems(ctx, biz.ItemFilter{
		CampusID:    req.CampusId,
		CategoryID:  req.CategoryId,
		Status:      itemStatusFromProto(req.Status),
		PageSize:    int(req.PageSize),
		AfterItemID: parseInt(req.Cursor),
	})
	if err != nil {
		return nil, apiError(err)
	}
	return listItemsReply(items), nil
}

func (s *MarketService) OffShelfItem(ctx context.Context, req *marketv1.OffShelfItemRequest) (*marketv1.ItemReply, error) {
	if err := requireSameUser(ctx, req.SellerId); err != nil {
		return nil, err
	}
	item, err := s.uc.OffShelfItem(ctx, req.ItemId, req.SellerId, req.Version)
	if err != nil {
		return nil, apiError(err)
	}
	return itemReply(item), nil
}

func (s *MarketService) CreatePurchaseRequest(ctx context.Context, req *marketv1.CreatePurchaseRequestRequest) (*marketv1.PurchaseRequestReply, error) {
	if err := requireSameUser(ctx, req.BuyerId); err != nil {
		return nil, err
	}
	pr, err := s.uc.CreatePurchaseRequest(ctx, &biz.PurchaseRequest{
		BuyerID:           req.BuyerId,
		CampusID:          req.CampusId,
		CategoryID:        req.CategoryId,
		Title:             req.Title,
		Description:       req.Description,
		ExpectedPriceCent: req.ExpectedPriceCent,
		Tags:              req.Tags,
	})
	if err != nil {
		return nil, apiError(err)
	}
	return &marketv1.PurchaseRequestReply{
		RequestId:         pr.ID,
		BuyerId:           pr.BuyerID,
		CampusId:          pr.CampusID,
		CategoryId:        pr.CategoryID,
		Title:             pr.Title,
		Description:       pr.Description,
		ExpectedPriceCent: pr.ExpectedPriceCent,
		Tags:              pr.Tags,
		CreatedAt:         pr.CreatedAt.Unix(),
	}, nil
}

func (s *MarketService) CreateReport(ctx context.Context, req *marketv1.CreateReportRequest) (*marketv1.AdminReportReply, error) {
	if err := requireSameUser(ctx, req.ReporterId); err != nil {
		return nil, err
	}
	report, err := s.uc.CreateReport(ctx, &biz.ReportRecord{
		RequestID:  req.RequestId,
		ReporterID: req.ReporterId,
		TargetType: req.TargetType,
		TargetID:   req.TargetId,
		Reason:     req.Reason,
	})
	if err != nil {
		return nil, apiError(err)
	}
	return reportReply(*report), nil
}

func (s *MarketService) SearchItems(ctx context.Context, req *marketv1.SearchItemsRequest) (*marketv1.ListItemsReply, error) {
	items, err := s.uc.SearchItems(ctx, biz.ItemFilter{
		Keyword:     req.Keyword,
		CampusID:    req.CampusId,
		CategoryID:  req.CategoryId,
		MinPrice:    req.MinPriceCent,
		MaxPrice:    req.MaxPriceCent,
		PageSize:    int(req.PageSize),
		AfterItemID: parseInt(req.Cursor),
	})
	if err != nil {
		return nil, apiError(err)
	}
	return listItemsReply(items), nil
}

func (s *MarketService) MatchPurchaseRequest(ctx context.Context, req *marketv1.MatchPurchaseRequestRequest) (*marketv1.ListItemsReply, error) {
	items, err := s.uc.MatchPurchaseRequest(ctx, req.RequestId, int(req.PageSize))
	if err != nil {
		return nil, apiError(err)
	}
	return listItemsReply(items), nil
}

func (s *MarketService) AdminListItems(ctx context.Context, req *marketv1.AdminListItemsRequest) (*marketv1.ListItemsReply, error) {
	items, err := s.uc.ListItems(ctx, biz.ItemFilter{
		CampusID:    req.CampusId,
		CategoryID:  req.CategoryId,
		Status:      itemStatusFromProto(req.Status),
		PageSize:    int(req.PageSize),
		AfterItemID: parseInt(req.Cursor),
	})
	if err != nil {
		return nil, apiError(err)
	}
	return listItemsReply(items), nil
}

func (s *MarketService) AdminGetItem(ctx context.Context, req *marketv1.GetItemRequest) (*marketv1.ItemReply, error) {
	return s.GetItem(ctx, req)
}

func (s *MarketService) AdminForceOffShelf(ctx context.Context, req *marketv1.AdminForceOffShelfRequest) (*marketv1.ItemReply, error) {
	item, err := s.uc.AdminForceOffShelf(ctx, adminID(ctx, req.AdminId), req.ItemId, req.Reason)
	if err != nil {
		return nil, apiError(err)
	}
	return itemReply(item), nil
}

func (s *MarketService) AdminListItemLogs(ctx context.Context, req *marketv1.AdminListItemLogsRequest) (*marketv1.AdminListItemLogsReply, error) {
	logs, err := s.uc.AdminListItemLogs(ctx, req.ItemId)
	if err != nil {
		return nil, apiError(err)
	}
	reply := &marketv1.AdminListItemLogsReply{Logs: make([]*marketv1.AdminItemStatusLog, 0, len(logs))}
	for _, l := range logs {
		reply.Logs = append(reply.Logs, &marketv1.AdminItemStatusLog{
			LogId:      l.ID,
			ItemId:     l.ItemID,
			FromStatus: string(l.FromStatus),
			ToStatus:   string(l.ToStatus),
			OperatorId: l.OperatorID,
			CreatedAt:  l.CreatedAt.Unix(),
		})
	}
	return reply, nil
}

func (s *MarketService) AdminListReports(ctx context.Context, req *marketv1.AdminListReportsRequest) (*marketv1.AdminListReportsReply, error) {
	reports, err := s.uc.AdminListReports(ctx, biz.ReportStatus(req.Status), int(req.PageSize), parseInt(req.Cursor))
	if err != nil {
		return nil, apiError(err)
	}
	reply := &marketv1.AdminListReportsReply{Reports: make([]*marketv1.AdminReportReply, 0, len(reports))}
	for _, report := range reports {
		reply.Reports = append(reply.Reports, reportReply(report))
	}
	if len(reports) > 0 {
		reply.NextCursor = strconv.FormatInt(reports[len(reports)-1].ID, 10)
	}
	return reply, nil
}

func (s *MarketService) AdminHandleReport(ctx context.Context, req *marketv1.AdminHandleReportRequest) (*marketv1.AdminReportReply, error) {
	report, err := s.uc.AdminHandleReport(ctx, adminID(ctx, req.AdminId), req.ReportId, biz.ReportStatus(req.Status), req.Note, req.ForceOffShelfItem)
	if err != nil {
		return nil, apiError(err)
	}
	return reportReply(*report), nil
}

func listItemsReply(items []*biz.Item) *marketv1.ListItemsReply {
	out := &marketv1.ListItemsReply{Items: make([]*marketv1.ItemReply, 0, len(items))}
	for _, item := range items {
		out.Items = append(out.Items, itemReply(item))
	}
	if len(items) > 0 {
		out.NextCursor = strconv.FormatInt(items[len(items)-1].ID, 10)
	}
	return out
}

func itemReply(item *biz.Item) *marketv1.ItemReply {
	return &marketv1.ItemReply{
		ItemId:      item.ID,
		SellerId:    item.SellerID,
		CampusId:    item.CampusID,
		CategoryId:  item.CategoryID,
		Title:       item.Title,
		Description: item.Description,
		PriceCent:   item.PriceCent,
		Status:      itemStatusToProto(item.Status),
		ImageUrls:   item.ImageURLs,
		Tags:        item.Tags,
		Version:     item.Version,
		CreatedAt:   item.CreatedAt.Unix(),
		UpdatedAt:   item.UpdatedAt.Unix(),
	}
}

func reportReply(report biz.ReportRecord) *marketv1.AdminReportReply {
	return &marketv1.AdminReportReply{
		ReportId:   report.ID,
		ReporterId: report.ReporterID,
		TargetType: report.TargetType,
		TargetId:   report.TargetID,
		Reason:     report.Reason,
		Status:     string(report.Status),
		HandlerId:  report.HandlerID,
		HandleNote: report.HandleNote,
		CreatedAt:  report.CreatedAt.Unix(),
		HandledAt:  report.HandledAt.Unix(),
	}
}

func itemStatusToProto(status biz.ItemStatus) marketv1.ItemStatus {
	switch status {
	case biz.ItemStatusDraft:
		return marketv1.ItemStatus_ITEM_STATUS_DRAFT
	case biz.ItemStatusReserved:
		return marketv1.ItemStatus_ITEM_STATUS_RESERVED
	case biz.ItemStatusSold:
		return marketv1.ItemStatus_ITEM_STATUS_SOLD
	case biz.ItemStatusOffShelf:
		return marketv1.ItemStatus_ITEM_STATUS_OFF_SHELF
	default:
		return marketv1.ItemStatus_ITEM_STATUS_ONLINE
	}
}

func itemStatusFromProto(status marketv1.ItemStatus) biz.ItemStatus {
	switch status {
	case marketv1.ItemStatus_ITEM_STATUS_DRAFT:
		return biz.ItemStatusDraft
	case marketv1.ItemStatus_ITEM_STATUS_ONLINE:
		return biz.ItemStatusOnline
	case marketv1.ItemStatus_ITEM_STATUS_RESERVED:
		return biz.ItemStatusReserved
	case marketv1.ItemStatus_ITEM_STATUS_SOLD:
		return biz.ItemStatusSold
	case marketv1.ItemStatus_ITEM_STATUS_OFF_SHELF:
		return biz.ItemStatusOffShelf
	default:
		return ""
	}
}

func parseInt(v string) int64 {
	n, _ := strconv.ParseInt(v, 10, 64)
	return n
}
