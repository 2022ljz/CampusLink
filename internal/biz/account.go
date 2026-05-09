package biz

import (
	"context"
	"strings"
	"time"

	"campuslink/internal/conf"
	"campuslink/internal/pkg/auth"
	"campuslink/internal/pkg/event"

	"golang.org/x/crypto/bcrypt"
)

type AccountUsecase struct {
	repo  AccountRepo
	audit AdminAuditRepo
	jwt   *auth.Manager
	conf  conf.Auth
	pub   EventPublisher
}

func NewAccountUsecase(repo AccountRepo, audit AdminAuditRepo, jwt *auth.Manager, cfg conf.Auth, pub EventPublisher) *AccountUsecase {
	return &AccountUsecase{repo: repo, audit: audit, jwt: jwt, conf: cfg, pub: pub}
}

func (uc *AccountUsecase) Register(ctx context.Context, email, password, nickname, campusID string) (*User, string, string, error) {
	email = strings.TrimSpace(strings.ToLower(email))
	if email == "" || len(password) < 6 || nickname == "" || campusID == "" {
		return nil, "", "", ErrConflict
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return nil, "", "", err
	}
	user := &User{
		Email:        email,
		Role:         uc.roleFor(0, email, "user"),
		PasswordHash: string(hash),
		Nickname:     nickname,
		CampusID:     campusID,
		CreditScore:  100,
		RiskStatus:   "normal",
		CreatedAt:    time.Now(),
		UpdatedAt:    time.Now(),
	}
	if err := uc.repo.CreateUser(ctx, user); err != nil {
		return nil, "", "", err
	}
	access, refresh, err := uc.issueTokens(user.ID)
	if err != nil {
		return nil, "", "", err
	}
	_ = uc.pub.Publish(ctx, "risk-events", event.New("UserRegistered", user.ID, user.ID, map[string]any{"email": user.Email}))
	return user, access, refresh, nil
}

func (uc *AccountUsecase) Login(ctx context.Context, email, password string) (*User, string, string, error) {
	user, err := uc.repo.FindUserByEmail(ctx, strings.TrimSpace(strings.ToLower(email)))
	if err != nil {
		return nil, "", "", err
	}
	if err := bcrypt.CompareHashAndPassword([]byte(user.PasswordHash), []byte(password)); err != nil {
		return nil, "", "", ErrInvalidCredential
	}
	access, refresh, err := uc.issueTokens(user.ID)
	if err != nil {
		return nil, "", "", err
	}
	return user, access, refresh, nil
}

func (uc *AccountUsecase) GetProfile(ctx context.Context, userID int64) (*User, error) {
	return uc.repo.FindUserByID(ctx, userID)
}

func (uc *AccountUsecase) UpdateProfile(ctx context.Context, user *User) (*User, error) {
	old, err := uc.repo.FindUserByID(ctx, user.ID)
	if err != nil {
		return nil, err
	}
	old.Nickname = nonEmpty(user.Nickname, old.Nickname)
	old.AvatarURL = user.AvatarURL
	old.Bio = user.Bio
	old.InterestCategories = user.InterestCategories
	old.UpdatedAt = time.Now()
	if err := uc.repo.UpdateProfile(ctx, old); err != nil {
		return nil, err
	}
	return old, nil
}

func (uc *AccountUsecase) AdjustCreditScore(ctx context.Context, userID int64, delta int, reason, eventID string) (*User, error) {
	return uc.repo.AdjustCredit(ctx, userID, delta, reason, eventID)
}

func (uc *AccountUsecase) AdminRestrictUser(ctx context.Context, adminID, userID int64, reason, eventID string) (*User, error) {
	if reason == "" {
		reason = "admin_restrict"
	}
	user, err := uc.repo.SetUserRiskStatus(ctx, userID, "restricted", reason, eventID)
	if err != nil {
		return nil, err
	}
	uc.recordAdmin(ctx, adminID, "restrict_user", "user", userID, reason)
	_ = uc.pub.Publish(ctx, "risk-events", event.New("UserRestrictedEvent", userID, adminID, map[string]any{"reason": reason}))
	return user, nil
}

func (uc *AccountUsecase) AdminRestoreUser(ctx context.Context, adminID, userID int64, reason, eventID string) (*User, error) {
	if reason == "" {
		reason = "admin_restore"
	}
	user, err := uc.repo.SetUserRiskStatus(ctx, userID, "normal", reason, eventID)
	if err != nil {
		return nil, err
	}
	uc.recordAdmin(ctx, adminID, "restore_user", "user", userID, reason)
	_ = uc.pub.Publish(ctx, "risk-events", event.New("UserRestoredEvent", userID, adminID, map[string]any{"reason": reason}))
	return user, nil
}

func (uc *AccountUsecase) AdminAdjustCreditScore(ctx context.Context, adminID, userID int64, delta int, reason, eventID string) (*User, error) {
	if reason == "" {
		reason = "admin_adjust_credit"
	}
	user, err := uc.repo.AdjustCredit(ctx, userID, delta, reason, eventID)
	if err != nil {
		return nil, err
	}
	uc.recordAdmin(ctx, adminID, "adjust_credit", "user", userID, reason)
	_ = uc.pub.Publish(ctx, "risk-events", event.New("CreditAdjustedEvent", userID, adminID, map[string]any{"delta": delta, "reason": reason}))
	return user, nil
}

func (uc *AccountUsecase) issueTokens(userID int64) (string, string, error) {
	role := uc.roleFor(userID, "", "user")
	if user, err := uc.repo.FindUserByID(context.Background(), userID); err == nil {
		role = uc.roleFor(userID, user.Email, user.Role)
	}
	access, err := uc.jwt.IssueWithRole(userID, role, "access", uc.conf.AccessTokenTTL)
	if err != nil {
		return "", "", err
	}
	refresh, err := uc.jwt.IssueWithRole(userID, role, "refresh", uc.conf.RefreshTokenTTL)
	if err != nil {
		return "", "", err
	}
	return access, refresh, nil
}

func (uc *AccountUsecase) roleFor(userID int64, email, fallback string) string {
	if fallback == "" {
		fallback = "user"
	}
	if userID != 0 {
		if _, ok := uc.conf.AdminUserIDs[userID]; ok {
			return "admin"
		}
	}
	if email != "" {
		if _, ok := uc.conf.AdminEmails[strings.ToLower(email)]; ok {
			return "admin"
		}
	}
	return fallback
}

func (uc *AccountUsecase) recordAdmin(ctx context.Context, adminID int64, operation, targetType string, targetID int64, reason string) {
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

func nonEmpty(v, fallback string) string {
	if v != "" {
		return v
	}
	return fallback
}
