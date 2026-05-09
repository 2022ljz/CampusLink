package data

import (
	"context"
	"sort"
	"strings"
	"sync"
	"time"

	"campuslink/internal/biz"
	"campuslink/internal/pkg/event"
)

type MemoryData struct {
	mu sync.RWMutex

	nextUserID     int64
	usersByID      map[int64]*biz.User
	userIDByEmail  map[string]int64
	creditEventIDs map[string]struct{}

	nextItemID     int64
	itemsByID      map[int64]*biz.Item
	nextItemLogID  int64
	itemLogs       map[int64][]biz.ItemStatusLog
	nextPurchaseID int64
	purchasesByID  map[int64]*biz.PurchaseRequest
	nextReportID   int64
	reportsByID    map[int64]*biz.ReportRecord
	reportRequests map[string]int64

	behaviorIDs map[string]struct{}
	behaviors   []biz.FeedBehavior
	exposures   map[int64]map[int64]time.Time
	interests   map[int64]map[string]float64

	nextTradeID    int64
	nextOfferID    int64
	nextTradeLogID int64
	tradesByID     map[int64]*biz.Trade
	tradeLogs      map[int64][]biz.TradeStatusLog
	requestIndex   map[string]int64

	events         []event.Envelope
	nextAdminLogID int64
	adminLogs      []biz.AdminOperationLog
}

func NewMemoryData() *MemoryData {
	return &MemoryData{
		nextUserID:     1000,
		usersByID:      make(map[int64]*biz.User),
		userIDByEmail:  make(map[string]int64),
		creditEventIDs: make(map[string]struct{}),
		nextItemID:     10000,
		itemsByID:      make(map[int64]*biz.Item),
		itemLogs:       make(map[int64][]biz.ItemStatusLog),
		nextPurchaseID: 20000,
		purchasesByID:  make(map[int64]*biz.PurchaseRequest),
		nextReportID:   50000,
		reportsByID:    make(map[int64]*biz.ReportRecord),
		reportRequests: make(map[string]int64),
		behaviorIDs:    make(map[string]struct{}),
		exposures:      make(map[int64]map[int64]time.Time),
		interests:      make(map[int64]map[string]float64),
		nextTradeID:    30000,
		nextOfferID:    40000,
		tradesByID:     make(map[int64]*biz.Trade),
		tradeLogs:      make(map[int64][]biz.TradeStatusLog),
		requestIndex:   make(map[string]int64),
	}
}

func (m *MemoryData) CreateUser(_ context.Context, user *biz.User) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.userIDByEmail[user.Email]; ok {
		return biz.ErrDuplicate
	}
	if user.Role == "" {
		user.Role = "user"
	}
	m.nextUserID++
	user.ID = m.nextUserID
	m.usersByID[user.ID] = cloneUser(user)
	m.userIDByEmail[user.Email] = user.ID
	return nil
}

func (m *MemoryData) FindUserByEmail(_ context.Context, email string) (*biz.User, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	id, ok := m.userIDByEmail[email]
	if !ok {
		return nil, biz.ErrNotFound
	}
	return cloneUser(m.usersByID[id]), nil
}

func (m *MemoryData) FindUserByID(_ context.Context, id int64) (*biz.User, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	user, ok := m.usersByID[id]
	if !ok {
		return nil, biz.ErrNotFound
	}
	return cloneUser(user), nil
}

func (m *MemoryData) UpdateProfile(_ context.Context, user *biz.User) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.usersByID[user.ID]; !ok {
		return biz.ErrNotFound
	}
	m.usersByID[user.ID] = cloneUser(user)
	return nil
}

func (m *MemoryData) AdjustCredit(_ context.Context, userID int64, delta int, reason, eventID string) (*biz.User, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	user, ok := m.usersByID[userID]
	if !ok {
		return nil, biz.ErrNotFound
	}
	if eventID != "" {
		if _, ok := m.creditEventIDs[eventID]; ok {
			return cloneUser(user), nil
		}
		m.creditEventIDs[eventID] = struct{}{}
	}
	user.CreditScore += delta
	if user.CreditScore < 60 {
		user.RiskStatus = "restricted"
		user.RiskReasons = appendUnique(user.RiskReasons, reason)
	}
	user.UpdatedAt = time.Now()
	return cloneUser(user), nil
}

func (m *MemoryData) SetUserRiskStatus(_ context.Context, userID int64, status, reason, eventID string) (*biz.User, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	user, ok := m.usersByID[userID]
	if !ok {
		return nil, biz.ErrNotFound
	}
	if eventID != "" {
		if _, ok := m.creditEventIDs[eventID]; ok {
			return cloneUser(user), nil
		}
		m.creditEventIDs[eventID] = struct{}{}
	}
	user.RiskStatus = status
	user.RiskReasons = appendUnique(user.RiskReasons, reason)
	user.UpdatedAt = time.Now()
	return cloneUser(user), nil
}

func (m *MemoryData) CreateItem(_ context.Context, item *biz.Item) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nextItemID++
	item.ID = m.nextItemID
	m.itemsByID[item.ID] = cloneItem(item)
	return nil
}

func (m *MemoryData) UpdateItem(_ context.Context, item *biz.Item, expectedVersion int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	old, ok := m.itemsByID[item.ID]
	if !ok {
		return biz.ErrNotFound
	}
	if expectedVersion != 0 && old.Version != expectedVersion {
		return biz.ErrConflict
	}
	item.Version = old.Version + 1
	m.itemsByID[item.ID] = cloneItem(item)
	return nil
}

func (m *MemoryData) FindItem(_ context.Context, id int64) (*biz.Item, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	item, ok := m.itemsByID[id]
	if !ok {
		return nil, biz.ErrNotFound
	}
	return cloneItem(item), nil
}

func (m *MemoryData) ListItems(_ context.Context, filter biz.ItemFilter) ([]*biz.Item, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*biz.Item, 0, len(m.itemsByID))
	for _, item := range m.itemsByID {
		if filter.AfterItemID > 0 && item.ID >= filter.AfterItemID {
			continue
		}
		if filter.CampusID != "" && item.CampusID != filter.CampusID {
			continue
		}
		if filter.CategoryID != "" && item.CategoryID != filter.CategoryID {
			continue
		}
		if filter.Status != "" && item.Status != filter.Status {
			continue
		}
		if filter.MinPrice > 0 && item.PriceCent < filter.MinPrice {
			continue
		}
		if filter.MaxPrice > 0 && item.PriceCent > filter.MaxPrice {
			continue
		}
		if filter.Keyword != "" && !containsText(item, filter.Keyword) {
			continue
		}
		out = append(out, cloneItem(item))
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].ID > out[j].ID
		}
		return out[i].CreatedAt.After(out[j].CreatedAt)
	})
	if filter.PageSize > 0 && len(out) > filter.PageSize {
		out = out[:filter.PageSize]
	}
	return out, nil
}

func (m *MemoryData) CreatePurchaseRequest(_ context.Context, pr *biz.PurchaseRequest) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nextPurchaseID++
	pr.ID = m.nextPurchaseID
	m.purchasesByID[pr.ID] = clonePurchase(pr)
	return nil
}

func (m *MemoryData) FindPurchaseRequest(_ context.Context, id int64) (*biz.PurchaseRequest, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	pr, ok := m.purchasesByID[id]
	if !ok {
		return nil, biz.ErrNotFound
	}
	return clonePurchase(pr), nil
}

func (m *MemoryData) UpdateItemStatus(_ context.Context, itemID int64, status biz.ItemStatus, expectedVersion int64) (*biz.Item, error) {
	return m.updateItemStatus(itemID, status, expectedVersion, 0, false)
}

func (m *MemoryData) ForceUpdateItemStatus(_ context.Context, itemID int64, status biz.ItemStatus, operatorID int64, _ string) (*biz.Item, error) {
	return m.updateItemStatus(itemID, status, 0, operatorID, true)
}

func (m *MemoryData) updateItemStatus(itemID int64, status biz.ItemStatus, expectedVersion int64, operatorID int64, force bool) (*biz.Item, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	item, ok := m.itemsByID[itemID]
	if !ok {
		return nil, biz.ErrNotFound
	}
	if expectedVersion != 0 && item.Version != expectedVersion {
		return nil, biz.ErrConflict
	}
	if !force && !validItemTransition(item.Status, status) {
		return nil, biz.ErrConflict
	}
	from := item.Status
	item.Status = status
	item.Version++
	item.UpdatedAt = time.Now()
	m.nextItemLogID++
	m.itemLogs[itemID] = append(m.itemLogs[itemID], biz.ItemStatusLog{
		ID: m.nextItemLogID, ItemID: itemID, FromStatus: from, ToStatus: status, OperatorID: operatorID, CreatedAt: item.UpdatedAt,
	})
	return cloneItem(item), nil
}

func (m *MemoryData) ListItemStatusLogs(_ context.Context, itemID int64) ([]biz.ItemStatusLog, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	logs := append([]biz.ItemStatusLog(nil), m.itemLogs[itemID]...)
	sort.Slice(logs, func(i, j int) bool { return logs[i].CreatedAt.After(logs[j].CreatedAt) })
	return logs, nil
}

func (m *MemoryData) ListReports(_ context.Context, status biz.ReportStatus, limit int, afterID int64) ([]biz.ReportRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]biz.ReportRecord, 0, len(m.reportsByID))
	for _, report := range m.reportsByID {
		if status != "" && report.Status != status {
			continue
		}
		if afterID > 0 && report.ID >= afterID {
			continue
		}
		out = append(out, *cloneReport(report))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID > out[j].ID })
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (m *MemoryData) CreateReport(_ context.Context, report *biz.ReportRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if report.RequestID != "" {
		if id, ok := m.reportRequests[report.RequestID]; ok {
			*report = *cloneReport(m.reportsByID[id])
			return nil
		}
	}
	m.nextReportID++
	report.ID = m.nextReportID
	m.reportsByID[report.ID] = cloneReport(report)
	if report.RequestID != "" {
		m.reportRequests[report.RequestID] = report.ID
	}
	return nil
}

func (m *MemoryData) FindReportByRequestID(_ context.Context, requestID string) (*biz.ReportRecord, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	id, ok := m.reportRequests[requestID]
	if !ok {
		return nil, false
	}
	return cloneReport(m.reportsByID[id]), true
}

func (m *MemoryData) HandleReport(_ context.Context, reportID, handlerID int64, status biz.ReportStatus, note string) (*biz.ReportRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	report, ok := m.reportsByID[reportID]
	if !ok {
		return nil, biz.ErrNotFound
	}
	report.Status = status
	report.HandlerID = handlerID
	report.HandleNote = note
	report.HandledAt = time.Now()
	return cloneReport(report), nil
}

func (m *MemoryData) BumpHotScore(_ context.Context, itemID int64, delta float64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	item, ok := m.itemsByID[itemID]
	if !ok {
		return biz.ErrNotFound
	}
	item.HotScore = item.HotScore*0.98 + delta
	item.UpdatedAt = time.Now()
	return nil
}

func (m *MemoryData) HotItems(_ context.Context, campusID string, limit int) ([]*biz.Item, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*biz.Item, 0)
	for _, item := range m.itemsByID {
		if item.Status == biz.ItemStatusOnline && (campusID == "" || item.CampusID == campusID) {
			out = append(out, cloneItem(item))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].HotScore > out[j].HotScore })
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (m *MemoryData) SaveBehavior(_ context.Context, b biz.FeedBehavior) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.behaviorIDs[b.EventID]; ok {
		return false, nil
	}
	m.behaviorIDs[b.EventID] = struct{}{}
	m.behaviors = append(m.behaviors, b)
	if b.ItemID != 0 {
		if item := m.itemsByID[b.ItemID]; item != nil {
			if _, ok := m.interests[b.UserID]; !ok {
				m.interests[b.UserID] = make(map[string]float64)
			}
			m.interests[b.UserID][item.CategoryID] += behaviorWeight(b.EventType)
		}
	}
	return true, nil
}

func (m *MemoryData) HasExposure(_ context.Context, userID, feedItemID int64) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	t, ok := m.exposures[userID][feedItemID]
	return ok && time.Since(t) < 72*time.Hour
}

func (m *MemoryData) SaveExposure(_ context.Context, userID, feedItemID int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.exposures[userID]; !ok {
		m.exposures[userID] = make(map[int64]time.Time)
	}
	m.exposures[userID][feedItemID] = time.Now()
	return nil
}

func (m *MemoryData) UserInterest(_ context.Context, userID int64) map[string]float64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return cloneFloatMap(m.interests[userID])
}

func (m *MemoryData) RefreshUserInterest(_ context.Context, userID int64) map[string]float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	scores := make(map[string]float64)
	for _, b := range m.behaviors {
		if b.UserID != userID {
			continue
		}
		if item := m.itemsByID[b.ItemID]; item != nil {
			scores[item.CategoryID] += behaviorWeight(b.EventType)
		}
	}
	m.interests[userID] = scores
	return cloneFloatMap(scores)
}

func (m *MemoryData) CreateTrade(_ context.Context, trade *biz.Trade, requestID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if requestID != "" {
		if _, ok := m.requestIndex[requestID]; ok {
			return biz.ErrIdempotentConflict
		}
	}
	m.nextTradeID++
	trade.ID = m.nextTradeID
	for i := range trade.Offers {
		m.nextOfferID++
		trade.Offers[i].ID = m.nextOfferID
	}
	m.tradesByID[trade.ID] = cloneTrade(trade)
	if requestID != "" {
		m.requestIndex[requestID] = trade.ID
	}
	return nil
}

func (m *MemoryData) FindTrade(_ context.Context, id int64) (*biz.Trade, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	trade, ok := m.tradesByID[id]
	if !ok {
		return nil, biz.ErrNotFound
	}
	return cloneTrade(trade), nil
}

func (m *MemoryData) SaveTrade(_ context.Context, trade *biz.Trade, expectedVersion int64, requestID string) error {
	return m.saveTrade(trade, expectedVersion, requestID, 0)
}

func (m *MemoryData) SaveTradeByAdmin(_ context.Context, trade *biz.Trade, expectedVersion int64, requestID string, operatorID int64) error {
	return m.saveTrade(trade, expectedVersion, requestID, operatorID)
}

func (m *MemoryData) saveTrade(trade *biz.Trade, expectedVersion int64, requestID string, operatorID int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	old, ok := m.tradesByID[trade.ID]
	if !ok {
		return biz.ErrNotFound
	}
	if expectedVersion != 0 && old.Version != expectedVersion {
		return biz.ErrConflict
	}
	from := old.Status
	for i := range trade.Offers {
		if trade.Offers[i].ID == 0 {
			m.nextOfferID++
			trade.Offers[i].ID = m.nextOfferID
		}
	}
	trade.Version = old.Version + 1
	m.tradesByID[trade.ID] = cloneTrade(trade)
	if from != trade.Status {
		m.nextTradeLogID++
		m.tradeLogs[trade.ID] = append(m.tradeLogs[trade.ID], biz.TradeStatusLog{
			ID: m.nextTradeLogID, TradeID: trade.ID, FromStatus: from, ToStatus: trade.Status, OperatorID: operatorID, CreatedAt: trade.UpdatedAt,
		})
	}
	if requestID != "" {
		m.requestIndex[requestID] = trade.ID
	}
	return nil
}

func (m *MemoryData) ListTradeStatusLogs(_ context.Context, tradeID int64) ([]biz.TradeStatusLog, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	logs := append([]biz.TradeStatusLog(nil), m.tradeLogs[tradeID]...)
	sort.Slice(logs, func(i, j int) bool { return logs[i].CreatedAt.After(logs[j].CreatedAt) })
	return logs, nil
}

func (m *MemoryData) FindByRequestID(_ context.Context, requestID string) (*biz.Trade, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	id, ok := m.requestIndex[requestID]
	if !ok {
		return nil, false
	}
	return cloneTrade(m.tradesByID[id]), true
}

func (m *MemoryData) Publish(_ context.Context, _ string, e event.Envelope) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.events = append(m.events, e)
	return nil
}

func (m *MemoryData) RecordAdminOperation(_ context.Context, l biz.AdminOperationLog) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nextAdminLogID++
	l.ID = m.nextAdminLogID
	if l.CreatedAt.IsZero() {
		l.CreatedAt = time.Now()
	}
	m.adminLogs = append(m.adminLogs, l)
	return nil
}

func containsText(item *biz.Item, keyword string) bool {
	keyword = strings.ToLower(keyword)
	if strings.Contains(strings.ToLower(item.Title), keyword) || strings.Contains(strings.ToLower(item.Description), keyword) {
		return true
	}
	for _, tag := range item.Tags {
		if strings.Contains(strings.ToLower(tag), keyword) {
			return true
		}
	}
	return false
}

func validItemTransition(from, to biz.ItemStatus) bool {
	if from == to {
		return true
	}
	switch from {
	case biz.ItemStatusOnline:
		return to == biz.ItemStatusReserved || to == biz.ItemStatusOffShelf || to == biz.ItemStatusSold
	case biz.ItemStatusReserved:
		return to == biz.ItemStatusOnline || to == biz.ItemStatusSold || to == biz.ItemStatusOffShelf
	case biz.ItemStatusDraft:
		return to == biz.ItemStatusOnline || to == biz.ItemStatusOffShelf
	default:
		return false
	}
}

func behaviorWeight(eventType string) float64 {
	switch eventType {
	case "click":
		return 1
	case "favorite":
		return 3
	case "offer":
		return 5
	case "hide":
		return -2
	case "report":
		return -5
	default:
		return 0.1
	}
}

func cloneUser(user *biz.User) *biz.User {
	if user == nil {
		return nil
	}
	cp := *user
	cp.InterestCategories = append([]string(nil), user.InterestCategories...)
	cp.RiskReasons = append([]string(nil), user.RiskReasons...)
	return &cp
}

func cloneReport(report *biz.ReportRecord) *biz.ReportRecord {
	if report == nil {
		return nil
	}
	cp := *report
	return &cp
}

func cloneItem(item *biz.Item) *biz.Item {
	if item == nil {
		return nil
	}
	cp := *item
	cp.ImageURLs = append([]string(nil), item.ImageURLs...)
	cp.Tags = append([]string(nil), item.Tags...)
	return &cp
}

func clonePurchase(pr *biz.PurchaseRequest) *biz.PurchaseRequest {
	if pr == nil {
		return nil
	}
	cp := *pr
	cp.Tags = append([]string(nil), pr.Tags...)
	return &cp
}

func cloneTrade(trade *biz.Trade) *biz.Trade {
	if trade == nil {
		return nil
	}
	cp := *trade
	cp.Offers = append([]biz.Offer(nil), trade.Offers...)
	if trade.Appointment != nil {
		app := *trade.Appointment
		cp.Appointment = &app
	}
	return &cp
}

func cloneFloatMap(in map[string]float64) map[string]float64 {
	out := make(map[string]float64, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func appendUnique(values []string, v string) []string {
	if v == "" {
		return values
	}
	for _, item := range values {
		if item == v {
			return values
		}
	}
	return append(values, v)
}
