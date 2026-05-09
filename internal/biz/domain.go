package biz

import (
	"context"
	"errors"
	"time"

	"campuslink/internal/pkg/event"
)

var (
	ErrNotFound           = errors.New("not found")
	ErrInvalidCredential  = errors.New("invalid credential")
	ErrDuplicate          = errors.New("duplicate")
	ErrConflict           = errors.New("conflict")
	ErrRateLimited        = errors.New("rate limited")
	ErrIdempotentConflict = errors.New("idempotent conflict")
)

type User struct {
	ID                 int64
	Email              string
	Role               string
	PasswordHash       string
	Nickname           string
	CampusID           string
	AvatarURL          string
	Bio                string
	InterestCategories []string
	CreditScore        int
	RiskStatus         string
	RiskReasons        []string
	CreatedAt          time.Time
	UpdatedAt          time.Time
}

type CreditRecord struct {
	EventID   string
	UserID    int64
	Delta     int
	Reason    string
	CreatedAt time.Time
}

type AdminOperationLog struct {
	ID         int64
	AdminID    int64
	Operation  string
	TargetType string
	TargetID   int64
	Reason     string
	CreatedAt  time.Time
}

type ItemStatus string

const (
	ItemStatusDraft    ItemStatus = "draft"
	ItemStatusOnline   ItemStatus = "online"
	ItemStatusReserved ItemStatus = "reserved"
	ItemStatusSold     ItemStatus = "sold"
	ItemStatusOffShelf ItemStatus = "off_shelf"
)

type Item struct {
	ID          int64
	SellerID    int64
	CampusID    string
	CategoryID  string
	Title       string
	Description string
	PriceCent   int64
	Status      ItemStatus
	ImageURLs   []string
	Tags        []string
	Version     int64
	HotScore    float64
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

type ItemStatusLog struct {
	ID         int64
	ItemID     int64
	FromStatus ItemStatus
	ToStatus   ItemStatus
	OperatorID int64
	CreatedAt  time.Time
}

type PurchaseRequest struct {
	ID                int64
	BuyerID           int64
	CampusID          string
	CategoryID        string
	Title             string
	Description       string
	ExpectedPriceCent int64
	Tags              []string
	CreatedAt         time.Time
}

type ItemFilter struct {
	CampusID    string
	CategoryID  string
	Status      ItemStatus
	Keyword     string
	MinPrice    int64
	MaxPrice    int64
	PageSize    int
	AfterItemID int64
}

type FeedBehavior struct {
	EventID    string
	UserID     int64
	FeedItemID int64
	ItemID     int64
	EventType  string
	CreatedAt  time.Time
}

type FeedCard struct {
	FeedItemID  int64
	ContentType string
	BizID       int64
	Title       string
	Summary     string
	CategoryID  string
	SellerID    int64
	PriceCent   int64
	RankScore   float64
	CreatedAt   time.Time
}

type FeedRankWeights struct {
	CategoryInterest float64
	KeywordMatch     float64
	CampusMatch      float64
	HotScore         float64
	SellerCredit     float64
	Freshness        float64
	PriceMatch       float64
}

type FeedRankWeightSource struct {
	Weights FeedRankWeights
	Source  string
}

type TradeStatus string

const (
	TradeStatusBargaining         TradeStatus = "bargaining"
	TradeStatusWaitingAppointment TradeStatus = "waiting_appointment"
	TradeStatusWaitingConfirm     TradeStatus = "waiting_confirm"
	TradeStatusWaitingMeet        TradeStatus = "waiting_meet"
	TradeStatusCompleted          TradeStatus = "completed"
	TradeStatusCancelled          TradeStatus = "cancelled"
	TradeStatusBuyerNoShow        TradeStatus = "buyer_no_show"
	TradeStatusSellerNoShow       TradeStatus = "seller_no_show"
	TradeStatusClosed             TradeStatus = "closed"
)

type Offer struct {
	ID         int64
	OperatorID int64
	PriceCent  int64
	CreatedAt  time.Time
}

type Appointment struct {
	Location        string
	MeetAt          time.Time
	BuyerConfirmed  bool
	SellerConfirmed bool
}

type Trade struct {
	ID                int64
	ItemID            int64
	BuyerID           int64
	SellerID          int64
	Status            TradeStatus
	AcceptedPriceCent int64
	Version           int64
	Offers            []Offer
	Appointment       *Appointment
	CreatedAt         time.Time
	UpdatedAt         time.Time
}

type TradeStatusLog struct {
	ID         int64
	TradeID    int64
	FromStatus TradeStatus
	ToStatus   TradeStatus
	OperatorID int64
	CreatedAt  time.Time
}

type ReportStatus string

const (
	ReportStatusPending  ReportStatus = "pending"
	ReportStatusHandled  ReportStatus = "handled"
	ReportStatusRejected ReportStatus = "rejected"
)

type ReportRecord struct {
	ID         int64
	RequestID  string
	ReporterID int64
	TargetType string
	TargetID   int64
	Reason     string
	Status     ReportStatus
	HandlerID  int64
	HandleNote string
	CreatedAt  time.Time
	HandledAt  time.Time
}

type AccountRepo interface {
	CreateUser(context.Context, *User) error
	FindUserByEmail(context.Context, string) (*User, error)
	FindUserByID(context.Context, int64) (*User, error)
	UpdateProfile(context.Context, *User) error
	AdjustCredit(context.Context, int64, int, string, string) (*User, error)
	SetUserRiskStatus(context.Context, int64, string, string, string) (*User, error)
}

type MarketRepo interface {
	CreateItem(context.Context, *Item) error
	UpdateItem(context.Context, *Item, int64) error
	FindItem(context.Context, int64) (*Item, error)
	ListItems(context.Context, ItemFilter) ([]*Item, error)
	CreatePurchaseRequest(context.Context, *PurchaseRequest) error
	FindPurchaseRequest(context.Context, int64) (*PurchaseRequest, error)
	UpdateItemStatus(context.Context, int64, ItemStatus, int64) (*Item, error)
	ForceUpdateItemStatus(context.Context, int64, ItemStatus, int64, string) (*Item, error)
	ListItemStatusLogs(context.Context, int64) ([]ItemStatusLog, error)
	CreateReport(context.Context, *ReportRecord) error
	FindReportByRequestID(context.Context, string) (*ReportRecord, bool)
	ListReports(context.Context, ReportStatus, int, int64) ([]ReportRecord, error)
	HandleReport(context.Context, int64, int64, ReportStatus, string) (*ReportRecord, error)
	BumpHotScore(context.Context, int64, float64) error
	HotItems(context.Context, string, int) ([]*Item, error)
}

type FeedRepo interface {
	SaveBehavior(context.Context, FeedBehavior) (bool, error)
	HasExposure(context.Context, int64, int64) bool
	SaveExposure(context.Context, int64, int64) error
	UserInterest(context.Context, int64) map[string]float64
	RefreshUserInterest(context.Context, int64) map[string]float64
}

type FeedRankWeightRepo interface {
	LoadFeedRankWeights(context.Context) (FeedRankWeightSource, error)
}

type TradeRepo interface {
	CreateTrade(context.Context, *Trade, string) error
	FindTrade(context.Context, int64) (*Trade, error)
	SaveTrade(context.Context, *Trade, int64, string) error
	SaveTradeByAdmin(context.Context, *Trade, int64, string, int64) error
	ListTradeStatusLogs(context.Context, int64) ([]TradeStatusLog, error)
	FindByRequestID(context.Context, string) (*Trade, bool)
}

type EventPublisher interface {
	Publish(context.Context, string, event.Envelope) error
}

type AdminAuditRepo interface {
	RecordAdminOperation(context.Context, AdminOperationLog) error
}
