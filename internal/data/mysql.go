package data

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"campuslink/internal/biz"

	_ "github.com/go-sql-driver/mysql"
)

type MySQLData struct {
	db  *sql.DB
	ids idGenerator
}

func NewMySQLData(db *sql.DB) *MySQLData {
	return &MySQLData{db: db}
}

func OpenMySQL(ctx context.Context, dsn string) (*sql.DB, error) {
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(30)
	db.SetMaxIdleConns(10)
	db.SetConnMaxLifetime(time.Hour)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return db, nil
}

func (m *MySQLData) Close() error {
	return m.db.Close()
}

func (m *MySQLData) CreateUser(ctx context.Context, user *biz.User) error {
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer rollback(tx)

	user.ID = m.ids.Next()
	if _, err := tx.ExecContext(ctx, `INSERT INTO users
		(id, email, role, password_hash, nickname, campus_id, risk_status, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		user.ID, user.Email, roleOrUser(user.Role), user.PasswordHash, user.Nickname, user.CampusID, user.RiskStatus, user.CreatedAt, user.UpdatedAt); err != nil {
		if isDuplicate(err) {
			return biz.ErrDuplicate
		}
		return err
	}
	interests, _ := json.Marshal(user.InterestCategories)
	if _, err := tx.ExecContext(ctx, `INSERT INTO user_profiles
		(user_id, avatar_url, bio, interest_categories, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?)`,
		user.ID, user.AvatarURL, user.Bio, string(interests), user.CreatedAt, user.UpdatedAt); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO user_credit_scores
		(user_id, score, created_at, updated_at) VALUES (?, ?, ?, ?)`,
		user.ID, user.CreditScore, user.CreatedAt, user.UpdatedAt); err != nil {
		return err
	}
	return tx.Commit()
}

func (m *MySQLData) FindUserByEmail(ctx context.Context, email string) (*biz.User, error) {
	return m.findUser(ctx, "u.email = ?", email)
}

func (m *MySQLData) FindUserByID(ctx context.Context, id int64) (*biz.User, error) {
	return m.findUser(ctx, "u.id = ?", id)
}

func (m *MySQLData) findUser(ctx context.Context, where string, args ...any) (*biz.User, error) {
	var user biz.User
	var interests sql.NullString
	row := m.db.QueryRowContext(ctx, `SELECT u.id, u.email, u.password_hash, u.nickname, u.campus_id,
		COALESCE(u.role, 'user'), COALESCE(p.avatar_url, ''), COALESCE(p.bio, ''), p.interest_categories,
		COALESCE(c.score, 100), u.risk_status, u.created_at, u.updated_at
		FROM users u
		LEFT JOIN user_profiles p ON p.user_id = u.id
		LEFT JOIN user_credit_scores c ON c.user_id = u.id
		WHERE `+where+` LIMIT 1`, args...)
	if err := row.Scan(&user.ID, &user.Email, &user.PasswordHash, &user.Nickname, &user.CampusID, &user.Role,
		&user.AvatarURL, &user.Bio, &interests, &user.CreditScore, &user.RiskStatus, &user.CreatedAt, &user.UpdatedAt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, biz.ErrNotFound
		}
		return nil, err
	}
	if interests.Valid && interests.String != "" {
		_ = json.Unmarshal([]byte(interests.String), &user.InterestCategories)
	}
	user.RiskReasons = m.riskReasons(ctx, user.ID)
	return &user, nil
}

func (m *MySQLData) SetUserRiskStatus(ctx context.Context, userID int64, status, reason, eventID string) (*biz.User, error) {
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer rollback(tx)
	if eventID == "" {
		eventID = fmt.Sprintf("risk-%d-%d", userID, m.ids.Next())
	}
	now := time.Now()
	delta := 0
	if status == "restricted" {
		delta = -1
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO user_risk_records
		(user_id, event_id, delta, reason, created_at) VALUES (?, ?, ?, ?, ?)`,
		userID, eventID, delta, reason, now); err != nil {
		if !isDuplicate(err) {
			return nil, err
		}
	}
	res, err := tx.ExecContext(ctx, `UPDATE users SET risk_status = ?, updated_at = ? WHERE id = ?`, status, now, userID)
	if err != nil {
		return nil, err
	}
	if affected, _ := res.RowsAffected(); affected == 0 {
		return nil, biz.ErrNotFound
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return m.FindUserByID(ctx, userID)
}

func (m *MySQLData) riskReasons(ctx context.Context, userID int64) []string {
	rows, err := m.db.QueryContext(ctx, `SELECT DISTINCT reason FROM user_risk_records
		WHERE user_id = ? AND delta < 0 ORDER BY created_at DESC LIMIT 10`, userID)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var reason string
		if rows.Scan(&reason) == nil {
			out = append(out, reason)
		}
	}
	return out
}

func (m *MySQLData) UpdateProfile(ctx context.Context, user *biz.User) error {
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer rollback(tx)
	if _, err := tx.ExecContext(ctx, `UPDATE users SET nickname = ?, updated_at = ? WHERE id = ?`,
		user.Nickname, user.UpdatedAt, user.ID); err != nil {
		return err
	}
	interests, _ := json.Marshal(user.InterestCategories)
	res, err := tx.ExecContext(ctx, `UPDATE user_profiles SET avatar_url = ?, bio = ?,
		interest_categories = ?, updated_at = ? WHERE user_id = ?`,
		user.AvatarURL, user.Bio, string(interests), user.UpdatedAt, user.ID)
	if err != nil {
		return err
	}
	if affected, _ := res.RowsAffected(); affected == 0 {
		return biz.ErrNotFound
	}
	return tx.Commit()
}

func (m *MySQLData) AdjustCredit(ctx context.Context, userID int64, delta int, reason, eventID string) (*biz.User, error) {
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer rollback(tx)

	if eventID == "" {
		eventID = fmt.Sprintf("credit-%d-%d", userID, m.ids.Next())
	}
	now := time.Now()
	if _, err := tx.ExecContext(ctx, `INSERT INTO user_risk_records
		(user_id, event_id, delta, reason, created_at) VALUES (?, ?, ?, ?, ?)`,
		userID, eventID, delta, reason, now); err != nil {
		if isDuplicate(err) {
			_ = tx.Commit()
			return m.FindUserByID(ctx, userID)
		}
		return nil, err
	}
	res, err := tx.ExecContext(ctx, `UPDATE user_credit_scores
		SET score = GREATEST(0, score + ?), updated_at = ? WHERE user_id = ?`, delta, now, userID)
	if err != nil {
		return nil, err
	}
	if affected, _ := res.RowsAffected(); affected == 0 {
		return nil, biz.ErrNotFound
	}
	if _, err := tx.ExecContext(ctx, `UPDATE users u JOIN user_credit_scores c ON c.user_id = u.id
		SET u.risk_status = CASE WHEN c.score < 60 THEN 'restricted' ELSE 'normal' END,
		    u.updated_at = ?
		WHERE u.id = ?`, now, userID); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return m.FindUserByID(ctx, userID)
}

func (m *MySQLData) CreateItem(ctx context.Context, item *biz.Item) error {
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer rollback(tx)
	item.ID = m.ids.Next()
	if _, err := tx.ExecContext(ctx, `INSERT INTO items
		(id, seller_id, campus_id, category_id, title, description, price_cent, status, version, hot_score, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		item.ID, item.SellerID, item.CampusID, item.CategoryID, item.Title, item.Description, item.PriceCent,
		item.Status, item.Version, item.HotScore, item.CreatedAt, item.UpdatedAt); err != nil {
		return err
	}
	if err := replaceItemChildren(ctx, tx, item); err != nil {
		return err
	}
	return tx.Commit()
}

func (m *MySQLData) UpdateItem(ctx context.Context, item *biz.Item, expectedVersion int64) error {
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer rollback(tx)
	old, err := findItemTx(ctx, tx, item.ID)
	if err != nil {
		return err
	}
	if expectedVersion != 0 && old.Version != expectedVersion {
		return biz.ErrConflict
	}
	item.Version = old.Version + 1
	res, err := tx.ExecContext(ctx, `UPDATE items SET title = ?, description = ?, price_cent = ?,
		status = ?, version = ?, updated_at = ? WHERE id = ? AND version = ?`,
		item.Title, item.Description, item.PriceCent, item.Status, item.Version, item.UpdatedAt, item.ID, old.Version)
	if err != nil {
		return err
	}
	if affected, _ := res.RowsAffected(); affected == 0 {
		return biz.ErrConflict
	}
	if err := replaceItemChildren(ctx, tx, item); err != nil {
		return err
	}
	return tx.Commit()
}

func (m *MySQLData) FindItem(ctx context.Context, id int64) (*biz.Item, error) {
	item, err := findItem(ctx, m.db, id)
	if err != nil {
		return nil, err
	}
	if err := m.loadItemChildren(ctx, item); err != nil {
		return nil, err
	}
	return item, nil
}

func (m *MySQLData) ListItems(ctx context.Context, filter biz.ItemFilter) ([]*biz.Item, error) {
	where := []string{"1=1"}
	args := make([]any, 0, 8)
	if filter.AfterItemID > 0 {
		where = append(where, "id < ?")
		args = append(args, filter.AfterItemID)
	}
	if filter.CampusID != "" {
		where = append(where, "campus_id = ?")
		args = append(args, filter.CampusID)
	}
	if filter.CategoryID != "" {
		where = append(where, "category_id = ?")
		args = append(args, filter.CategoryID)
	}
	if filter.Status != "" {
		where = append(where, "status = ?")
		args = append(args, filter.Status)
	}
	if filter.MinPrice > 0 {
		where = append(where, "price_cent >= ?")
		args = append(args, filter.MinPrice)
	}
	if filter.MaxPrice > 0 {
		where = append(where, "price_cent <= ?")
		args = append(args, filter.MaxPrice)
	}
	if filter.Keyword != "" {
		where = append(where, "(title LIKE ? OR description LIKE ?)")
		kw := "%" + filter.Keyword + "%"
		args = append(args, kw, kw)
	}
	limit := filter.PageSize
	if limit <= 0 || limit > 200 {
		limit = 20
	}
	args = append(args, limit)
	rows, err := m.db.QueryContext(ctx, `SELECT id, seller_id, campus_id, category_id, title, description,
		price_cent, status, version, hot_score, created_at, updated_at FROM items
		WHERE `+strings.Join(where, " AND ")+` ORDER BY created_at DESC, id DESC LIMIT ?`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*biz.Item
	for rows.Next() {
		item, err := scanItem(rows)
		if err != nil {
			return nil, err
		}
		if err := m.loadItemChildren(ctx, item); err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, rows.Err()
}

func (m *MySQLData) CreatePurchaseRequest(ctx context.Context, pr *biz.PurchaseRequest) error {
	pr.ID = m.ids.Next()
	tags, _ := json.Marshal(pr.Tags)
	_, err := m.db.ExecContext(ctx, `INSERT INTO purchase_requests
		(id, buyer_id, campus_id, category_id, title, description, expected_price_cent, tags, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		pr.ID, pr.BuyerID, pr.CampusID, pr.CategoryID, pr.Title, pr.Description, pr.ExpectedPriceCent,
		string(tags), pr.CreatedAt, pr.CreatedAt)
	return err
}

func (m *MySQLData) FindPurchaseRequest(ctx context.Context, id int64) (*biz.PurchaseRequest, error) {
	var pr biz.PurchaseRequest
	var tags sql.NullString
	err := m.db.QueryRowContext(ctx, `SELECT id, buyer_id, campus_id, category_id, title, description,
		expected_price_cent, tags, created_at FROM purchase_requests WHERE id = ?`, id).
		Scan(&pr.ID, &pr.BuyerID, &pr.CampusID, &pr.CategoryID, &pr.Title, &pr.Description,
			&pr.ExpectedPriceCent, &tags, &pr.CreatedAt)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, biz.ErrNotFound
		}
		return nil, err
	}
	if tags.Valid && tags.String != "" {
		_ = json.Unmarshal([]byte(tags.String), &pr.Tags)
	}
	return &pr, nil
}

func (m *MySQLData) UpdateItemStatus(ctx context.Context, itemID int64, status biz.ItemStatus, expectedVersion int64) (*biz.Item, error) {
	return m.updateItemStatus(ctx, itemID, status, expectedVersion, 0, "", false)
}

func (m *MySQLData) ForceUpdateItemStatus(ctx context.Context, itemID int64, status biz.ItemStatus, operatorID int64, reason string) (*biz.Item, error) {
	return m.updateItemStatus(ctx, itemID, status, 0, operatorID, reason, true)
}

func (m *MySQLData) updateItemStatus(ctx context.Context, itemID int64, status biz.ItemStatus, expectedVersion int64, operatorID int64, _ string, force bool) (*biz.Item, error) {
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer rollback(tx)
	item, err := findItemTx(ctx, tx, itemID)
	if err != nil {
		return nil, err
	}
	if expectedVersion != 0 && item.Version != expectedVersion {
		return nil, biz.ErrConflict
	}
	if !force && !validItemTransition(item.Status, status) {
		return nil, biz.ErrConflict
	}
	now := time.Now()
	res, err := tx.ExecContext(ctx, `UPDATE items SET status = ?, version = version + 1, updated_at = ?
		WHERE id = ? AND version = ?`, status, now, itemID, item.Version)
	if err != nil {
		return nil, err
	}
	if affected, _ := res.RowsAffected(); affected == 0 {
		return nil, biz.ErrConflict
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO item_status_logs
		(item_id, from_status, to_status, operator_id, created_at) VALUES (?, ?, ?, ?, ?)`,
		itemID, item.Status, status, operatorID, now); err != nil {
		return nil, err
	}
	item.Status = status
	item.Version++
	item.UpdatedAt = now
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return item, nil
}

func (m *MySQLData) ListItemStatusLogs(ctx context.Context, itemID int64) ([]biz.ItemStatusLog, error) {
	rows, err := m.db.QueryContext(ctx, `SELECT id, item_id, from_status, to_status, operator_id, created_at
		FROM item_status_logs WHERE item_id = ? ORDER BY created_at DESC, id DESC`, itemID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []biz.ItemStatusLog
	for rows.Next() {
		var l biz.ItemStatusLog
		if err := rows.Scan(&l.ID, &l.ItemID, &l.FromStatus, &l.ToStatus, &l.OperatorID, &l.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, l)
	}
	return out, rows.Err()
}

func (m *MySQLData) ListReports(ctx context.Context, status biz.ReportStatus, limit int, afterID int64) ([]biz.ReportRecord, error) {
	where := []string{"1=1"}
	args := make([]any, 0, 4)
	if status != "" {
		where = append(where, "status = ?")
		args = append(args, status)
	}
	if afterID > 0 {
		where = append(where, "id < ?")
		args = append(args, afterID)
	}
	args = append(args, limit)
	rows, err := m.db.QueryContext(ctx, `SELECT id, request_id, reporter_id, target_type, target_id, reason, status,
		handler_id, handle_note, created_at, handled_at FROM report_records WHERE `+strings.Join(where, " AND ")+`
		ORDER BY created_at DESC, id DESC LIMIT ?`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []biz.ReportRecord
	for rows.Next() {
		report, err := scanReport(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, report)
	}
	return out, rows.Err()
}

func (m *MySQLData) CreateReport(ctx context.Context, report *biz.ReportRecord) error {
	var requestID any
	if report.RequestID != "" {
		requestID = report.RequestID
	}
	res, err := m.db.ExecContext(ctx, `INSERT INTO report_records
		(request_id, reporter_id, target_type, target_id, reason, status, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)`,
		requestID, report.ReporterID, report.TargetType, report.TargetID, report.Reason, report.Status, report.CreatedAt)
	if err != nil {
		if isDuplicate(err) && report.RequestID != "" {
			existed, ok := m.FindReportByRequestID(ctx, report.RequestID)
			if ok {
				*report = *existed
				return nil
			}
		}
		return err
	}
	report.ID, _ = res.LastInsertId()
	return nil
}

func (m *MySQLData) FindReportByRequestID(ctx context.Context, requestID string) (*biz.ReportRecord, bool) {
	if requestID == "" {
		return nil, false
	}
	report, err := scanReport(m.db.QueryRowContext(ctx, `SELECT id, request_id, reporter_id, target_type, target_id, reason, status,
		handler_id, handle_note, created_at, handled_at FROM report_records WHERE request_id = ?`, requestID))
	if err != nil {
		return nil, false
	}
	return &report, true
}

func (m *MySQLData) HandleReport(ctx context.Context, reportID, handlerID int64, status biz.ReportStatus, note string) (*biz.ReportRecord, error) {
	now := time.Now()
	res, err := m.db.ExecContext(ctx, `UPDATE report_records SET status = ?, handler_id = ?,
		handle_note = ?, handled_at = ? WHERE id = ?`, status, handlerID, note, now, reportID)
	if err != nil {
		return nil, err
	}
	if affected, _ := res.RowsAffected(); affected == 0 {
		return nil, biz.ErrNotFound
	}
	report, err := scanReport(m.db.QueryRowContext(ctx, `SELECT id, request_id, reporter_id, target_type, target_id, reason, status,
		handler_id, handle_note, created_at, handled_at FROM report_records WHERE id = ?`, reportID))
	return &report, err
}

func (m *MySQLData) BumpHotScore(ctx context.Context, itemID int64, delta float64) error {
	res, err := m.db.ExecContext(ctx, `UPDATE items SET hot_score = hot_score * 0.98 + ?, updated_at = ?
		WHERE id = ?`, delta, time.Now(), itemID)
	if err != nil {
		return err
	}
	if affected, _ := res.RowsAffected(); affected == 0 {
		return biz.ErrNotFound
	}
	return nil
}

func (m *MySQLData) HotItems(ctx context.Context, campusID string, limit int) ([]*biz.Item, error) {
	if limit <= 0 || limit > 200 {
		limit = 20
	}
	where := "status = ?"
	args := []any{biz.ItemStatusOnline}
	if campusID != "" {
		where += " AND campus_id = ?"
		args = append(args, campusID)
	}
	args = append(args, limit)
	rows, err := m.db.QueryContext(ctx, `SELECT id, seller_id, campus_id, category_id, title, description,
		price_cent, status, version, hot_score, created_at, updated_at FROM items
		WHERE `+where+` ORDER BY hot_score DESC, created_at DESC LIMIT ?`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*biz.Item
	for rows.Next() {
		item, err := scanItem(rows)
		if err != nil {
			return nil, err
		}
		if err := m.loadItemChildren(ctx, item); err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, rows.Err()
}

func (m *MySQLData) SaveBehavior(ctx context.Context, b biz.FeedBehavior) (bool, error) {
	_, err := m.db.ExecContext(ctx, `INSERT INTO feed_behavior_events
		(event_id, user_id, feed_item_id, item_id, event_type, created_at) VALUES (?, ?, ?, ?, ?, ?)`,
		b.EventID, b.UserID, b.FeedItemID, b.ItemID, b.EventType, b.CreatedAt)
	if err != nil {
		if isDuplicate(err) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func (m *MySQLData) HasExposure(ctx context.Context, userID, feedItemID int64) bool {
	var n int
	err := m.db.QueryRowContext(ctx, `SELECT COUNT(1) FROM user_feed_exposures
		WHERE user_id = ? AND feed_item_id = ? AND created_at >= ?`,
		userID, feedItemID, time.Now().Add(-72*time.Hour)).Scan(&n)
	return err == nil && n > 0
}

func (m *MySQLData) SaveExposure(ctx context.Context, userID, feedItemID int64) error {
	_, err := m.db.ExecContext(ctx, `INSERT INTO user_feed_exposures
		(user_id, feed_item_id, created_at) VALUES (?, ?, ?)
		ON DUPLICATE KEY UPDATE created_at = VALUES(created_at)`,
		userID, feedItemID, time.Now())
	return err
}

func (m *MySQLData) UserInterest(ctx context.Context, userID int64) map[string]float64 {
	return m.RefreshUserInterest(ctx, userID)
}

func (m *MySQLData) RefreshUserInterest(ctx context.Context, userID int64) map[string]float64 {
	rows, err := m.db.QueryContext(ctx, `SELECT i.category_id, b.event_type FROM feed_behavior_events b
		JOIN items i ON i.id = b.item_id WHERE b.user_id = ?`, userID)
	if err != nil {
		return map[string]float64{}
	}
	defer rows.Close()
	out := map[string]float64{}
	for rows.Next() {
		var category, eventType string
		if rows.Scan(&category, &eventType) == nil {
			out[category] += behaviorWeight(eventType)
		}
	}
	return out
}

func (m *MySQLData) CreateTrade(ctx context.Context, trade *biz.Trade, requestID string) error {
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer rollback(tx)
	if requestID != "" {
		if _, ok := findRequestTx(ctx, tx, requestID); ok {
			return biz.ErrIdempotentConflict
		}
	}
	trade.ID = m.ids.Next()
	if _, err := tx.ExecContext(ctx, `INSERT INTO trade_orders
		(id, item_id, buyer_id, seller_id, status, accepted_price_cent, version, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		trade.ID, trade.ItemID, trade.BuyerID, trade.SellerID, trade.Status, trade.AcceptedPriceCent,
		trade.Version, trade.CreatedAt, trade.UpdatedAt); err != nil {
		return err
	}
	if err := saveOffers(ctx, tx, &m.ids, trade); err != nil {
		return err
	}
	if requestID != "" {
		if err := saveRequestTx(ctx, tx, requestID, "trade", trade.ID); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (m *MySQLData) FindTrade(ctx context.Context, id int64) (*biz.Trade, error) {
	trade, err := findTrade(ctx, m.db, id)
	if err != nil {
		return nil, err
	}
	if err := loadTradeChildren(ctx, m.db, trade); err != nil {
		return nil, err
	}
	return trade, nil
}

func (m *MySQLData) SaveTrade(ctx context.Context, trade *biz.Trade, expectedVersion int64, requestID string) error {
	return m.saveTrade(ctx, trade, expectedVersion, requestID, 0)
}

func (m *MySQLData) SaveTradeByAdmin(ctx context.Context, trade *biz.Trade, expectedVersion int64, requestID string, operatorID int64) error {
	return m.saveTrade(ctx, trade, expectedVersion, requestID, operatorID)
}

func (m *MySQLData) saveTrade(ctx context.Context, trade *biz.Trade, expectedVersion int64, requestID string, operatorID int64) error {
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer rollback(tx)
	old, err := findTradeTx(ctx, tx, trade.ID)
	if err != nil {
		return err
	}
	if expectedVersion != 0 && old.Version != expectedVersion {
		return biz.ErrConflict
	}
	trade.Version = old.Version + 1
	res, err := tx.ExecContext(ctx, `UPDATE trade_orders SET status = ?, accepted_price_cent = ?,
		version = ?, updated_at = ? WHERE id = ? AND version = ?`,
		trade.Status, trade.AcceptedPriceCent, trade.Version, trade.UpdatedAt, trade.ID, old.Version)
	if err != nil {
		return err
	}
	if affected, _ := res.RowsAffected(); affected == 0 {
		return biz.ErrConflict
	}
	if old.Status != trade.Status {
		if _, err := tx.ExecContext(ctx, `INSERT INTO trade_status_logs
			(trade_id, from_status, to_status, operator_id, created_at) VALUES (?, ?, ?, ?, ?)`,
			trade.ID, old.Status, trade.Status, operatorID, trade.UpdatedAt); err != nil {
			return err
		}
	}
	if err := saveOffers(ctx, tx, &m.ids, trade); err != nil {
		return err
	}
	if err := saveAppointment(ctx, tx, trade); err != nil {
		return err
	}
	if requestID != "" {
		if err := saveRequestTx(ctx, tx, requestID, "trade", trade.ID); err != nil {
			if isDuplicate(err) {
				return biz.ErrIdempotentConflict
			}
			return err
		}
	}
	return tx.Commit()
}

func (m *MySQLData) ListTradeStatusLogs(ctx context.Context, tradeID int64) ([]biz.TradeStatusLog, error) {
	rows, err := m.db.QueryContext(ctx, `SELECT id, trade_id, from_status, to_status, operator_id, created_at
		FROM trade_status_logs WHERE trade_id = ? ORDER BY created_at DESC, id DESC`, tradeID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []biz.TradeStatusLog
	for rows.Next() {
		var l biz.TradeStatusLog
		if err := rows.Scan(&l.ID, &l.TradeID, &l.FromStatus, &l.ToStatus, &l.OperatorID, &l.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, l)
	}
	return out, rows.Err()
}

func (m *MySQLData) RecordAdminOperation(ctx context.Context, log biz.AdminOperationLog) error {
	if log.CreatedAt.IsZero() {
		log.CreatedAt = time.Now()
	}
	_, err := m.db.ExecContext(ctx, `INSERT INTO admin_operation_logs
		(admin_id, operation, target_type, target_id, reason, created_at)
		VALUES (?, ?, ?, ?, ?, ?)`, log.AdminID, log.Operation, log.TargetType, log.TargetID, log.Reason, log.CreatedAt)
	return err
}

func (m *MySQLData) FindByRequestID(ctx context.Context, requestID string) (*biz.Trade, bool) {
	if requestID == "" {
		return nil, false
	}
	var bizID int64
	err := m.db.QueryRowContext(ctx, `SELECT biz_id FROM idempotent_requests
		WHERE request_id = ? AND biz_type = 'trade'`, requestID).Scan(&bizID)
	if err != nil {
		return nil, false
	}
	trade, err := m.FindTrade(ctx, bizID)
	return trade, err == nil
}

func replaceItemChildren(ctx context.Context, tx *sql.Tx, item *biz.Item) error {
	if _, err := tx.ExecContext(ctx, `DELETE FROM item_images WHERE item_id = ?`, item.ID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM item_tags WHERE item_id = ?`, item.ID); err != nil {
		return err
	}
	now := time.Now()
	for i, url := range item.ImageURLs {
		if _, err := tx.ExecContext(ctx, `INSERT INTO item_images
			(item_id, image_url, sort_no, created_at, updated_at) VALUES (?, ?, ?, ?, ?)`,
			item.ID, url, i, now, now); err != nil {
			return err
		}
	}
	for _, tag := range item.Tags {
		if _, err := tx.ExecContext(ctx, `INSERT INTO item_tags
			(item_id, tag, created_at, updated_at) VALUES (?, ?, ?, ?)`, item.ID, tag, now, now); err != nil {
			return err
		}
	}
	return nil
}

func findItem(ctx context.Context, db queryer, id int64) (*biz.Item, error) {
	row := db.QueryRowContext(ctx, `SELECT id, seller_id, campus_id, category_id, title, description,
		price_cent, status, version, hot_score, created_at, updated_at FROM items WHERE id = ?`, id)
	item, err := scanItem(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, biz.ErrNotFound
		}
		return nil, err
	}
	return item, nil
}

func findItemTx(ctx context.Context, tx *sql.Tx, id int64) (*biz.Item, error) {
	row := tx.QueryRowContext(ctx, `SELECT id, seller_id, campus_id, category_id, title, description,
		price_cent, status, version, hot_score, created_at, updated_at FROM items WHERE id = ? FOR UPDATE`, id)
	item, err := scanItem(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, biz.ErrNotFound
		}
		return nil, err
	}
	return item, nil
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanItem(row rowScanner) (*biz.Item, error) {
	var item biz.Item
	err := row.Scan(&item.ID, &item.SellerID, &item.CampusID, &item.CategoryID, &item.Title, &item.Description,
		&item.PriceCent, &item.Status, &item.Version, &item.HotScore, &item.CreatedAt, &item.UpdatedAt)
	return &item, err
}

func (m *MySQLData) loadItemChildren(ctx context.Context, item *biz.Item) error {
	imgRows, err := m.db.QueryContext(ctx, `SELECT image_url FROM item_images WHERE item_id = ? ORDER BY sort_no, id`, item.ID)
	if err != nil {
		return err
	}
	defer imgRows.Close()
	for imgRows.Next() {
		var url string
		if err := imgRows.Scan(&url); err != nil {
			return err
		}
		item.ImageURLs = append(item.ImageURLs, url)
	}
	tagRows, err := m.db.QueryContext(ctx, `SELECT tag FROM item_tags WHERE item_id = ? ORDER BY id`, item.ID)
	if err != nil {
		return err
	}
	defer tagRows.Close()
	for tagRows.Next() {
		var tag string
		if err := tagRows.Scan(&tag); err != nil {
			return err
		}
		item.Tags = append(item.Tags, tag)
	}
	return tagRows.Err()
}

func findTrade(ctx context.Context, db queryer, id int64) (*biz.Trade, error) {
	row := db.QueryRowContext(ctx, `SELECT id, item_id, buyer_id, seller_id, status,
		accepted_price_cent, version, created_at, updated_at FROM trade_orders WHERE id = ?`, id)
	trade, err := scanTrade(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, biz.ErrNotFound
		}
		return nil, err
	}
	return trade, nil
}

func findTradeTx(ctx context.Context, tx *sql.Tx, id int64) (*biz.Trade, error) {
	row := tx.QueryRowContext(ctx, `SELECT id, item_id, buyer_id, seller_id, status,
		accepted_price_cent, version, created_at, updated_at FROM trade_orders WHERE id = ? FOR UPDATE`, id)
	trade, err := scanTrade(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, biz.ErrNotFound
		}
		return nil, err
	}
	return trade, nil
}

func scanTrade(row rowScanner) (*biz.Trade, error) {
	var trade biz.Trade
	err := row.Scan(&trade.ID, &trade.ItemID, &trade.BuyerID, &trade.SellerID, &trade.Status,
		&trade.AcceptedPriceCent, &trade.Version, &trade.CreatedAt, &trade.UpdatedAt)
	return &trade, err
}

func scanReport(row rowScanner) (biz.ReportRecord, error) {
	var report biz.ReportRecord
	var requestID sql.NullString
	var handled sql.NullTime
	err := row.Scan(&report.ID, &requestID, &report.ReporterID, &report.TargetType, &report.TargetID, &report.Reason, &report.Status,
		&report.HandlerID, &report.HandleNote, &report.CreatedAt, &handled)
	if requestID.Valid {
		report.RequestID = requestID.String
	}
	if handled.Valid {
		report.HandledAt = handled.Time
	}
	return report, err
}

func loadTradeChildren(ctx context.Context, db queryer, trade *biz.Trade) error {
	rows, err := db.QueryContext(ctx, `SELECT id, operator_id, price_cent, created_at
		FROM offer_records WHERE trade_id = ? ORDER BY created_at, id`, trade.ID)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var offer biz.Offer
		if err := rows.Scan(&offer.ID, &offer.OperatorID, &offer.PriceCent, &offer.CreatedAt); err != nil {
			return err
		}
		trade.Offers = append(trade.Offers, offer)
	}
	var app biz.Appointment
	err = db.QueryRowContext(ctx, `SELECT location, meet_at, buyer_confirmed, seller_confirmed
		FROM appointments WHERE trade_id = ? ORDER BY id DESC LIMIT 1`, trade.ID).
		Scan(&app.Location, &app.MeetAt, &app.BuyerConfirmed, &app.SellerConfirmed)
	if err == nil {
		trade.Appointment = &app
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	return rows.Err()
}

func saveOffers(ctx context.Context, tx *sql.Tx, ids *idGenerator, trade *biz.Trade) error {
	for i := range trade.Offers {
		if trade.Offers[i].ID != 0 {
			continue
		}
		trade.Offers[i].ID = ids.Next()
		if _, err := tx.ExecContext(ctx, `INSERT INTO offer_records
			(id, trade_id, operator_id, price_cent, created_at) VALUES (?, ?, ?, ?, ?)`,
			trade.Offers[i].ID, trade.ID, trade.Offers[i].OperatorID, trade.Offers[i].PriceCent, trade.Offers[i].CreatedAt); err != nil {
			return err
		}
	}
	return nil
}

func saveAppointment(ctx context.Context, tx *sql.Tx, trade *biz.Trade) error {
	if trade.Appointment == nil {
		return nil
	}
	now := time.Now()
	_, err := tx.ExecContext(ctx, `INSERT INTO appointments
		(trade_id, location, meet_at, buyer_confirmed, seller_confirmed, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)
		ON DUPLICATE KEY UPDATE location = VALUES(location), meet_at = VALUES(meet_at),
		buyer_confirmed = VALUES(buyer_confirmed), seller_confirmed = VALUES(seller_confirmed),
		updated_at = VALUES(updated_at)`,
		trade.ID, trade.Appointment.Location, trade.Appointment.MeetAt,
		trade.Appointment.BuyerConfirmed, trade.Appointment.SellerConfirmed, now, now)
	return err
}

func findRequestTx(ctx context.Context, tx *sql.Tx, requestID string) (int64, bool) {
	var id int64
	err := tx.QueryRowContext(ctx, `SELECT biz_id FROM idempotent_requests WHERE request_id = ?`, requestID).Scan(&id)
	return id, err == nil
}

func saveRequestTx(ctx context.Context, tx *sql.Tx, requestID, bizType string, bizID int64) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO idempotent_requests
		(request_id, biz_type, biz_id, created_at) VALUES (?, ?, ?, ?)`, requestID, bizType, bizID, time.Now())
	return err
}

type queryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func rollback(tx *sql.Tx) {
	_ = tx.Rollback()
}

func isDuplicate(err error) bool {
	return err != nil && strings.Contains(err.Error(), "Duplicate entry")
}

func roleOrUser(role string) string {
	if role == "" {
		return "user"
	}
	return role
}

var _ biz.AccountRepo = (*MySQLData)(nil)
var _ biz.MarketRepo = (*MySQLData)(nil)
var _ biz.FeedRepo = (*MySQLData)(nil)
var _ biz.TradeRepo = (*MySQLData)(nil)
var _ biz.AdminAuditRepo = (*MySQLData)(nil)
