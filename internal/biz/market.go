package biz

import (
	"context"
	"strings"
	"time"

	"campuslink/internal/pkg/event"
)

type MarketUsecase struct {
	repo    MarketRepo
	account AccountRepo
	audit   AdminAuditRepo
	pub     EventPublisher
}

func NewMarketUsecase(repo MarketRepo, account AccountRepo, audit AdminAuditRepo, pub EventPublisher) *MarketUsecase {
	return &MarketUsecase{repo: repo, account: account, audit: audit, pub: pub}
}

func (uc *MarketUsecase) CreateItem(ctx context.Context, item *Item) (*Item, error) {
	if item.SellerID == 0 || item.Title == "" || item.CampusID == "" || item.CategoryID == "" || item.PriceCent <= 0 {
		return nil, ErrConflict
	}
	if err := uc.ensureUserActive(ctx, item.SellerID); err != nil {
		return nil, err
	}
	now := time.Now()
	item.Status = ItemStatusOnline
	item.Version = 1
	item.CreatedAt = now
	item.UpdatedAt = now
	if err := uc.repo.CreateItem(ctx, item); err != nil {
		return nil, err
	}
	_ = uc.pub.Publish(ctx, "item-events", event.New("ItemPublishedEvent", item.ID, item.SellerID, map[string]any{"item_id": item.ID}))
	return item, nil
}

func (uc *MarketUsecase) UpdateItem(ctx context.Context, item *Item, expectedVersion int64) (*Item, error) {
	old, err := uc.repo.FindItem(ctx, item.ID)
	if err != nil {
		return nil, err
	}
	if old.SellerID != item.SellerID || old.Status == ItemStatusSold {
		return nil, ErrConflict
	}
	old.Title = nonEmpty(item.Title, old.Title)
	old.Description = item.Description
	if item.PriceCent > 0 {
		old.PriceCent = item.PriceCent
	}
	if item.ImageURLs != nil {
		old.ImageURLs = item.ImageURLs
	}
	if item.Tags != nil {
		old.Tags = item.Tags
	}
	old.UpdatedAt = time.Now()
	if err := uc.repo.UpdateItem(ctx, old, expectedVersion); err != nil {
		return nil, err
	}
	_ = uc.pub.Publish(ctx, "item-events", event.New("ItemUpdatedEvent", old.ID, old.SellerID, map[string]any{"item_id": old.ID}))
	return old, nil
}

func (uc *MarketUsecase) GetItem(ctx context.Context, itemID int64) (*Item, error) {
	return uc.repo.FindItem(ctx, itemID)
}

func (uc *MarketUsecase) ListItems(ctx context.Context, filter ItemFilter) ([]*Item, error) {
	if filter.PageSize <= 0 || filter.PageSize > 50 {
		filter.PageSize = 20
	}
	return uc.repo.ListItems(ctx, filter)
}

func (uc *MarketUsecase) OffShelfItem(ctx context.Context, itemID, sellerID, version int64) (*Item, error) {
	item, err := uc.repo.FindItem(ctx, itemID)
	if err != nil {
		return nil, err
	}
	if item.SellerID != sellerID || item.Status == ItemStatusSold {
		return nil, ErrConflict
	}
	item, err = uc.repo.UpdateItemStatus(ctx, itemID, ItemStatusOffShelf, version)
	if err != nil {
		return nil, err
	}
	_ = uc.pub.Publish(ctx, "item-events", event.New("ItemOffShelfEvent", item.ID, sellerID, map[string]any{"item_id": item.ID}))
	return item, nil
}

func (uc *MarketUsecase) CreatePurchaseRequest(ctx context.Context, pr *PurchaseRequest) (*PurchaseRequest, error) {
	if pr.BuyerID == 0 || pr.Title == "" || pr.CampusID == "" || pr.CategoryID == "" {
		return nil, ErrConflict
	}
	if err := uc.ensureUserActive(ctx, pr.BuyerID); err != nil {
		return nil, err
	}
	pr.CreatedAt = time.Now()
	if err := uc.repo.CreatePurchaseRequest(ctx, pr); err != nil {
		return nil, err
	}
	_ = uc.pub.Publish(ctx, "item-events", event.New("PurchaseRequestCreatedEvent", pr.ID, pr.BuyerID, map[string]any{"request_id": pr.ID}))
	return pr, nil
}

func (uc *MarketUsecase) CreateReport(ctx context.Context, report *ReportRecord) (*ReportRecord, error) {
	if report.RequestID != "" {
		if existed, ok := uc.repo.FindReportByRequestID(ctx, report.RequestID); ok {
			return existed, nil
		}
	}
	if report.ReporterID == 0 || report.TargetType == "" || report.TargetID == 0 || report.Reason == "" {
		return nil, ErrConflict
	}
	report.Status = ReportStatusPending
	report.CreatedAt = time.Now()
	if err := uc.repo.CreateReport(ctx, report); err != nil {
		return nil, err
	}
	_ = uc.pub.Publish(ctx, "risk-events", event.New("ReportCreatedEvent", report.ID, report.ReporterID, map[string]any{
		"target_type": report.TargetType,
		"target_id":   report.TargetID,
	}))
	return report, nil
}

func (uc *MarketUsecase) AdminForceOffShelf(ctx context.Context, adminID, itemID int64, reason string) (*Item, error) {
	if reason == "" {
		reason = "admin_force_off_shelf"
	}
	item, err := uc.repo.ForceUpdateItemStatus(ctx, itemID, ItemStatusOffShelf, adminID, reason)
	if err != nil {
		return nil, err
	}
	uc.recordAdmin(ctx, adminID, "force_off_shelf_item", "item", itemID, reason)
	_ = uc.pub.Publish(ctx, "item-events", event.New("ItemOffShelfEvent", item.ID, adminID, map[string]any{"item_id": item.ID, "reason": reason}))
	return item, nil
}

func (uc *MarketUsecase) AdminListItemLogs(ctx context.Context, itemID int64) ([]ItemStatusLog, error) {
	return uc.repo.ListItemStatusLogs(ctx, itemID)
}

func (uc *MarketUsecase) AdminListReports(ctx context.Context, status ReportStatus, pageSize int, afterID int64) ([]ReportRecord, error) {
	if pageSize <= 0 || pageSize > 100 {
		pageSize = 20
	}
	return uc.repo.ListReports(ctx, status, pageSize, afterID)
}

func (uc *MarketUsecase) AdminHandleReport(ctx context.Context, adminID, reportID int64, status ReportStatus, note string, forceOffShelf bool) (*ReportRecord, error) {
	if status == "" {
		status = ReportStatusHandled
	}
	report, err := uc.repo.HandleReport(ctx, reportID, adminID, status, note)
	if err != nil {
		return nil, err
	}
	uc.recordAdmin(ctx, adminID, "handle_report", "report", reportID, note)
	if forceOffShelf && report.TargetType == "item" {
		_, _ = uc.AdminForceOffShelf(ctx, adminID, report.TargetID, "report:"+report.Reason)
	}
	return report, nil
}

func (uc *MarketUsecase) ensureUserActive(ctx context.Context, userID int64) error {
	if uc.account == nil {
		return nil
	}
	user, err := uc.account.FindUserByID(ctx, userID)
	if err != nil {
		return err
	}
	if user.RiskStatus == "restricted" {
		return ErrConflict
	}
	return nil
}

func (uc *MarketUsecase) recordAdmin(ctx context.Context, adminID int64, operation, targetType string, targetID int64, reason string) {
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

func (uc *MarketUsecase) SearchItems(ctx context.Context, filter ItemFilter) ([]*Item, error) {
	filter.Keyword = strings.TrimSpace(filter.Keyword)
	filter.Status = ItemStatusOnline
	return uc.ListItems(ctx, filter)
}

func (uc *MarketUsecase) MatchPurchaseRequest(ctx context.Context, requestID int64, pageSize int) ([]*Item, error) {
	pr, err := uc.repo.FindPurchaseRequest(ctx, requestID)
	if err != nil {
		return nil, err
	}
	return uc.SearchItems(ctx, ItemFilter{
		CampusID:   pr.CampusID,
		CategoryID: pr.CategoryID,
		Keyword:    pr.Title,
		MaxPrice:   pr.ExpectedPriceCent,
		PageSize:   pageSize,
	})
}
