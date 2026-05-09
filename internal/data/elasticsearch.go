package data

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"campuslink/internal/biz"
	"campuslink/internal/pkg/event"
)

const (
	itemsIndex            = "items_index"
	purchaseRequestsIndex = "purchase_requests_index"
)

type ElasticsearchIndex struct {
	endpoint string
	http     *http.Client
}

func NewElasticsearchIndex(endpoint string) *ElasticsearchIndex {
	return &ElasticsearchIndex{
		endpoint: strings.TrimRight(endpoint, "/"),
		http:     &http.Client{Timeout: 2 * time.Second},
	}
}

func (e *ElasticsearchIndex) Ping(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, e.endpoint, nil)
	if err != nil {
		return err
	}
	resp, err := e.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("elasticsearch ping status %d", resp.StatusCode)
	}
	return nil
}

func (e *ElasticsearchIndex) EnsureItemsIndex(ctx context.Context) error {
	return e.ensureIndex(ctx, itemsIndex, itemsIndexMapping)
}

func (e *ElasticsearchIndex) EnsurePurchaseRequestsIndex(ctx context.Context) error {
	return e.ensureIndex(ctx, purchaseRequestsIndex, purchaseRequestsIndexMapping)
}

func (e *ElasticsearchIndex) ensureIndex(ctx context.Context, index, mapping string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, e.endpoint+"/"+index, bytes.NewReader([]byte(mapping)))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := e.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusCreated {
		return nil
	}
	var body struct {
		Error struct {
			Type string `json:"type"`
		} `json:"error"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&body)
	if body.Error.Type == "resource_already_exists_exception" {
		return nil
	}
	return fmt.Errorf("ensure %s status %d", index, resp.StatusCode)
}

func (e *ElasticsearchIndex) IndexItem(ctx context.Context, item *biz.Item) error {
	if item == nil {
		return nil
	}
	doc := itemDocument{
		ItemID:      item.ID,
		Title:       item.Title,
		Description: item.Description,
		CategoryID:  item.CategoryID,
		Tags:        item.Tags,
		PriceCent:   item.PriceCent,
		CampusID:    item.CampusID,
		SellerID:    item.SellerID,
		Status:      string(item.Status),
		HotScore:    item.HotScore,
		CreatedAt:   item.CreatedAt,
		UpdatedAt:   item.UpdatedAt,
	}
	body, err := json.Marshal(doc)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, e.endpoint+"/"+itemsIndex+"/_doc/"+strconv.FormatInt(item.ID, 10), bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := e.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("index item %d status %d", item.ID, resp.StatusCode)
	}
	return nil
}

func (e *ElasticsearchIndex) DeleteItem(ctx context.Context, itemID int64) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, e.endpoint+"/"+itemsIndex+"/_doc/"+strconv.FormatInt(itemID, 10), nil)
	if err != nil {
		return err
	}
	resp, err := e.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil
	}
	if resp.StatusCode >= 300 {
		return fmt.Errorf("delete item %d status %d", itemID, resp.StatusCode)
	}
	return nil
}

func (e *ElasticsearchIndex) IndexPurchaseRequest(ctx context.Context, pr *biz.PurchaseRequest) error {
	if pr == nil {
		return nil
	}
	doc := purchaseRequestDocument{
		RequestID:         pr.ID,
		BuyerID:           pr.BuyerID,
		CampusID:          pr.CampusID,
		CategoryID:        pr.CategoryID,
		Title:             pr.Title,
		Description:       pr.Description,
		ExpectedPriceCent: pr.ExpectedPriceCent,
		Tags:              pr.Tags,
		CreatedAt:         pr.CreatedAt,
	}
	body, err := json.Marshal(doc)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, e.endpoint+"/"+purchaseRequestsIndex+"/_doc/"+strconv.FormatInt(pr.ID, 10), bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := e.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("index purchase request %d status %d", pr.ID, resp.StatusCode)
	}
	return nil
}

func (e *ElasticsearchIndex) SearchItems(ctx context.Context, filter biz.ItemFilter) ([]*biz.Item, error) {
	limit := filter.PageSize
	if limit <= 0 || limit > 50 {
		limit = 20
	}
	query := map[string]any{
		"size": limit,
		"sort": []any{
			map[string]any{"_score": map[string]any{"order": "desc"}},
			map[string]any{"item_id": map[string]any{"order": "desc"}},
		},
		"query": buildItemSearchQuery(filter),
	}
	body, err := json.Marshal(query)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.endpoint+"/"+itemsIndex+"/_search", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := e.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		buf, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("search items status %d: %s", resp.StatusCode, string(buf))
	}
	var result struct {
		Hits struct {
			Hits []struct {
				Source itemDocument `json:"_source"`
			} `json:"hits"`
		} `json:"hits"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, err
	}
	out := make([]*biz.Item, 0, len(result.Hits.Hits))
	for _, hit := range result.Hits.Hits {
		out = append(out, hit.Source.Item())
	}
	return out, nil
}

type ESMarketRepo struct {
	base  biz.MarketRepo
	index *ElasticsearchIndex
}

func NewESMarketRepo(base biz.MarketRepo, index *ElasticsearchIndex) *ESMarketRepo {
	return &ESMarketRepo{base: base, index: index}
}

func (r *ESMarketRepo) CreateItem(ctx context.Context, item *biz.Item) error {
	return r.base.CreateItem(ctx, item)
}

func (r *ESMarketRepo) UpdateItem(ctx context.Context, item *biz.Item, expectedVersion int64) error {
	return r.base.UpdateItem(ctx, item, expectedVersion)
}

func (r *ESMarketRepo) FindItem(ctx context.Context, id int64) (*biz.Item, error) {
	return r.base.FindItem(ctx, id)
}

func (r *ESMarketRepo) ListItems(ctx context.Context, filter biz.ItemFilter) ([]*biz.Item, error) {
	if filter.Keyword != "" && filter.Status == biz.ItemStatusOnline {
		items, err := r.index.SearchItems(ctx, filter)
		if err == nil {
			return items, nil
		}
	}
	return r.base.ListItems(ctx, filter)
}

func (r *ESMarketRepo) CreatePurchaseRequest(ctx context.Context, pr *biz.PurchaseRequest) error {
	return r.base.CreatePurchaseRequest(ctx, pr)
}

func (r *ESMarketRepo) FindPurchaseRequest(ctx context.Context, id int64) (*biz.PurchaseRequest, error) {
	return r.base.FindPurchaseRequest(ctx, id)
}

func (r *ESMarketRepo) UpdateItemStatus(ctx context.Context, itemID int64, status biz.ItemStatus, expectedVersion int64) (*biz.Item, error) {
	item, err := r.base.UpdateItemStatus(ctx, itemID, status, expectedVersion)
	if err != nil {
		return nil, err
	}
	if item.Status == biz.ItemStatusOnline {
		_ = r.index.IndexItem(ctx, item)
	} else {
		_ = r.index.DeleteItem(ctx, item.ID)
	}
	return item, nil
}

func (r *ESMarketRepo) ForceUpdateItemStatus(ctx context.Context, itemID int64, status biz.ItemStatus, operatorID int64, reason string) (*biz.Item, error) {
	item, err := r.base.ForceUpdateItemStatus(ctx, itemID, status, operatorID, reason)
	if err != nil {
		return nil, err
	}
	if item.Status == biz.ItemStatusOnline {
		_ = r.index.IndexItem(ctx, item)
	} else {
		_ = r.index.DeleteItem(ctx, item.ID)
	}
	return item, nil
}

func (r *ESMarketRepo) ListItemStatusLogs(ctx context.Context, itemID int64) ([]biz.ItemStatusLog, error) {
	return r.base.ListItemStatusLogs(ctx, itemID)
}

func (r *ESMarketRepo) ListReports(ctx context.Context, status biz.ReportStatus, limit int, afterID int64) ([]biz.ReportRecord, error) {
	return r.base.ListReports(ctx, status, limit, afterID)
}

func (r *ESMarketRepo) CreateReport(ctx context.Context, report *biz.ReportRecord) error {
	return r.base.CreateReport(ctx, report)
}

func (r *ESMarketRepo) FindReportByRequestID(ctx context.Context, requestID string) (*biz.ReportRecord, bool) {
	return r.base.FindReportByRequestID(ctx, requestID)
}

func (r *ESMarketRepo) HandleReport(ctx context.Context, reportID, handlerID int64, status biz.ReportStatus, note string) (*biz.ReportRecord, error) {
	return r.base.HandleReport(ctx, reportID, handlerID, status, note)
}

func (r *ESMarketRepo) BumpHotScore(ctx context.Context, itemID int64, delta float64) error {
	if err := r.base.BumpHotScore(ctx, itemID, delta); err != nil {
		return err
	}
	item, err := r.base.FindItem(ctx, itemID)
	if err == nil && item.Status == biz.ItemStatusOnline {
		_ = r.index.IndexItem(ctx, item)
	}
	return nil
}

func (r *ESMarketRepo) HotItems(ctx context.Context, campusID string, limit int) ([]*biz.Item, error) {
	return r.base.HotItems(ctx, campusID, limit)
}

type ItemIndexHandler struct {
	market biz.MarketRepo
	index  *ElasticsearchIndex
}

func NewItemIndexHandler(market biz.MarketRepo, index *ElasticsearchIndex) *ItemIndexHandler {
	return &ItemIndexHandler{market: market, index: index}
}

func (h *ItemIndexHandler) HandleEvent(ctx context.Context, topic string, e event.Envelope) error {
	if topic != "item-events" {
		return nil
	}
	switch e.EventType {
	case "ItemPublishedEvent", "ItemUpdatedEvent":
		return h.indexItem(ctx, e)
	case "PurchaseRequestCreatedEvent":
		return h.indexPurchaseRequest(ctx, e)
	default:
		return nil
	}
}

func (h *ItemIndexHandler) indexItem(ctx context.Context, e event.Envelope) error {
	item, err := h.market.FindItem(ctx, e.BizID)
	if err != nil {
		if errors.Is(err, biz.ErrNotFound) {
			return nil
		}
		return err
	}
	if item.Status == biz.ItemStatusOnline {
		return h.index.IndexItem(ctx, item)
	}
	return h.index.DeleteItem(ctx, item.ID)
}

func (h *ItemIndexHandler) indexPurchaseRequest(ctx context.Context, e event.Envelope) error {
	pr, err := h.market.FindPurchaseRequest(ctx, e.BizID)
	if err != nil {
		if errors.Is(err, biz.ErrNotFound) {
			return nil
		}
		return err
	}
	return h.index.IndexPurchaseRequest(ctx, pr)
}

type itemDocument struct {
	ItemID      int64     `json:"item_id"`
	Title       string    `json:"title"`
	Description string    `json:"description"`
	CategoryID  string    `json:"category_id"`
	Tags        []string  `json:"tags"`
	PriceCent   int64     `json:"price_cent"`
	CampusID    string    `json:"campus_id"`
	SellerID    int64     `json:"seller_id"`
	Status      string    `json:"status"`
	HotScore    float64   `json:"hot_score"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

type purchaseRequestDocument struct {
	RequestID         int64     `json:"request_id"`
	BuyerID           int64     `json:"buyer_id"`
	CampusID          string    `json:"campus_id"`
	CategoryID        string    `json:"category_id"`
	Title             string    `json:"title"`
	Description       string    `json:"description"`
	ExpectedPriceCent int64     `json:"expected_price_cent"`
	Tags              []string  `json:"tags"`
	CreatedAt         time.Time `json:"created_at"`
}

func (d itemDocument) Item() *biz.Item {
	return &biz.Item{
		ID:          d.ItemID,
		SellerID:    d.SellerID,
		CampusID:    d.CampusID,
		CategoryID:  d.CategoryID,
		Title:       d.Title,
		Description: d.Description,
		PriceCent:   d.PriceCent,
		Status:      biz.ItemStatus(d.Status),
		Tags:        append([]string(nil), d.Tags...),
		HotScore:    d.HotScore,
		CreatedAt:   d.CreatedAt,
		UpdatedAt:   d.UpdatedAt,
	}
}

func buildItemSearchQuery(filter biz.ItemFilter) map[string]any {
	must := make([]any, 0, 1)
	filters := []any{map[string]any{"term": map[string]any{"status": string(biz.ItemStatusOnline)}}}
	if filter.Keyword != "" {
		must = append(must, map[string]any{"multi_match": map[string]any{
			"query":  filter.Keyword,
			"fields": []string{"title^3", "description", "tags^2"},
		}})
	}
	if filter.CampusID != "" {
		filters = append(filters, map[string]any{"term": map[string]any{"campus_id": filter.CampusID}})
	}
	if filter.CategoryID != "" {
		filters = append(filters, map[string]any{"term": map[string]any{"category_id": filter.CategoryID}})
	}
	if filter.MinPrice > 0 || filter.MaxPrice > 0 {
		priceRange := map[string]any{}
		if filter.MinPrice > 0 {
			priceRange["gte"] = filter.MinPrice
		}
		if filter.MaxPrice > 0 {
			priceRange["lte"] = filter.MaxPrice
		}
		filters = append(filters, map[string]any{"range": map[string]any{"price_cent": priceRange}})
	}
	if filter.AfterItemID > 0 {
		filters = append(filters, map[string]any{"range": map[string]any{"item_id": map[string]any{"lt": filter.AfterItemID}}})
	}
	if len(must) == 0 {
		must = append(must, map[string]any{"match_all": map[string]any{}})
	}
	return map[string]any{"bool": map[string]any{"must": must, "filter": filters}}
}

const itemsIndexMapping = `{
  "mappings": {
    "properties": {
      "item_id": {"type": "long"},
      "title": {"type": "text", "fields": {"keyword": {"type": "keyword"}}},
      "description": {"type": "text"},
      "category_id": {"type": "keyword"},
      "tags": {"type": "keyword"},
      "price_cent": {"type": "long"},
      "campus_id": {"type": "keyword"},
      "seller_id": {"type": "long"},
      "status": {"type": "keyword"},
      "hot_score": {"type": "double"},
      "created_at": {"type": "date"},
      "updated_at": {"type": "date"}
    }
  }
}`

const purchaseRequestsIndexMapping = `{
  "mappings": {
    "properties": {
      "request_id": {"type": "long"},
      "buyer_id": {"type": "long"},
      "campus_id": {"type": "keyword"},
      "category_id": {"type": "keyword"},
      "title": {"type": "text", "fields": {"keyword": {"type": "keyword"}}},
      "description": {"type": "text"},
      "expected_price_cent": {"type": "long"},
      "tags": {"type": "keyword"},
      "created_at": {"type": "date"}
    }
  }
}`

var _ biz.MarketRepo = (*ESMarketRepo)(nil)
var _ EventHandler = (*ItemIndexHandler)(nil)
