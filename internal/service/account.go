package service

import (
	"context"
	stderrors "errors"

	accountv1 "campuslink/api/account/v1"
	"campuslink/internal/biz"

	kerrors "github.com/go-kratos/kratos/v2/errors"
)

type AccountService struct {
	accountv1.UnimplementedAccountServer
	uc *biz.AccountUsecase
}

func NewAccountService(uc *biz.AccountUsecase) *AccountService {
	return &AccountService{uc: uc}
}

func (s *AccountService) Register(ctx context.Context, req *accountv1.RegisterRequest) (*accountv1.AuthReply, error) {
	user, access, refresh, err := s.uc.Register(ctx, req.Email, req.Password, req.Nickname, req.CampusId)
	if err != nil {
		return nil, apiError(err)
	}
	return authReply(user.ID, access, refresh), nil
}

func (s *AccountService) Login(ctx context.Context, req *accountv1.LoginRequest) (*accountv1.AuthReply, error) {
	user, access, refresh, err := s.uc.Login(ctx, req.Email, req.Password)
	if err != nil {
		return nil, apiError(err)
	}
	return authReply(user.ID, access, refresh), nil
}

func (s *AccountService) GetProfile(ctx context.Context, req *accountv1.GetProfileRequest) (*accountv1.ProfileReply, error) {
	if err := requireSameUser(ctx, req.UserId); err != nil {
		return nil, err
	}
	user, err := s.uc.GetProfile(ctx, req.UserId)
	if err != nil {
		return nil, apiError(err)
	}
	return profileReply(user), nil
}

func (s *AccountService) UpdateProfile(ctx context.Context, req *accountv1.UpdateProfileRequest) (*accountv1.ProfileReply, error) {
	if err := requireSameUser(ctx, req.UserId); err != nil {
		return nil, err
	}
	user, err := s.uc.UpdateProfile(ctx, &biz.User{
		ID:                 req.UserId,
		Nickname:           req.Nickname,
		AvatarURL:          req.AvatarUrl,
		Bio:                req.Bio,
		InterestCategories: req.InterestCategories,
	})
	if err != nil {
		return nil, apiError(err)
	}
	return profileReply(user), nil
}

func (s *AccountService) GetCreditScore(ctx context.Context, req *accountv1.GetCreditScoreRequest) (*accountv1.CreditScoreReply, error) {
	if err := requireSameUser(ctx, req.UserId); err != nil {
		return nil, err
	}
	user, err := s.uc.GetProfile(ctx, req.UserId)
	if err != nil {
		return nil, apiError(err)
	}
	return &accountv1.CreditScoreReply{UserId: user.ID, Score: int32(user.CreditScore)}, nil
}

func (s *AccountService) AdjustCreditScore(ctx context.Context, req *accountv1.AdjustCreditScoreRequest) (*accountv1.CreditScoreReply, error) {
	if err := requireSameUser(ctx, req.UserId); err != nil {
		return nil, err
	}
	user, err := s.uc.AdjustCreditScore(ctx, req.UserId, int(req.Delta), req.Reason, req.EventId)
	if err != nil {
		return nil, apiError(err)
	}
	return &accountv1.CreditScoreReply{UserId: user.ID, Score: int32(user.CreditScore)}, nil
}

func (s *AccountService) GetUserRiskStatus(ctx context.Context, req *accountv1.GetUserRiskStatusRequest) (*accountv1.RiskStatusReply, error) {
	if err := requireSameUser(ctx, req.UserId); err != nil {
		return nil, err
	}
	user, err := s.uc.GetProfile(ctx, req.UserId)
	if err != nil {
		return nil, apiError(err)
	}
	return &accountv1.RiskStatusReply{UserId: user.ID, Status: user.RiskStatus, Reasons: user.RiskReasons}, nil
}

func (s *AccountService) AdminGetUserRiskStatus(ctx context.Context, req *accountv1.GetUserRiskStatusRequest) (*accountv1.RiskStatusReply, error) {
	user, err := s.uc.GetProfile(ctx, req.UserId)
	if err != nil {
		return nil, apiError(err)
	}
	return &accountv1.RiskStatusReply{UserId: user.ID, Status: user.RiskStatus, Reasons: user.RiskReasons}, nil
}

func (s *AccountService) AdminRestrictUser(ctx context.Context, req *accountv1.AdminUserRiskRequest) (*accountv1.RiskStatusReply, error) {
	user, err := s.uc.AdminRestrictUser(ctx, adminID(ctx, req.AdminId), req.UserId, req.Reason, req.EventId)
	if err != nil {
		return nil, apiError(err)
	}
	return &accountv1.RiskStatusReply{UserId: user.ID, Status: user.RiskStatus, Reasons: user.RiskReasons}, nil
}

func (s *AccountService) AdminRestoreUser(ctx context.Context, req *accountv1.AdminUserRiskRequest) (*accountv1.RiskStatusReply, error) {
	user, err := s.uc.AdminRestoreUser(ctx, adminID(ctx, req.AdminId), req.UserId, req.Reason, req.EventId)
	if err != nil {
		return nil, apiError(err)
	}
	return &accountv1.RiskStatusReply{UserId: user.ID, Status: user.RiskStatus, Reasons: user.RiskReasons}, nil
}

func (s *AccountService) AdminAdjustCreditScore(ctx context.Context, req *accountv1.AdminAdjustCreditScoreRequest) (*accountv1.CreditScoreReply, error) {
	user, err := s.uc.AdminAdjustCreditScore(ctx, adminID(ctx, req.AdminId), req.UserId, int(req.Delta), req.Reason, req.EventId)
	if err != nil {
		return nil, apiError(err)
	}
	return &accountv1.CreditScoreReply{UserId: user.ID, Score: int32(user.CreditScore)}, nil
}

func authReply(userID int64, access, refresh string) *accountv1.AuthReply {
	return &accountv1.AuthReply{UserId: userID, AccessToken: access, RefreshToken: refresh, ExpiresIn: 7200}
}

func profileReply(user *biz.User) *accountv1.ProfileReply {
	return &accountv1.ProfileReply{
		UserId:             user.ID,
		Email:              user.Email,
		Nickname:           user.Nickname,
		CampusId:           user.CampusID,
		AvatarUrl:          user.AvatarURL,
		Bio:                user.Bio,
		InterestCategories: user.InterestCategories,
		CreatedAt:          user.CreatedAt.Unix(),
	}
}

func apiError(err error) error {
	switch {
	case stderrors.Is(err, biz.ErrNotFound):
		return kerrors.NotFound("NOT_FOUND", err.Error())
	case stderrors.Is(err, biz.ErrInvalidCredential):
		return kerrors.Unauthorized("INVALID_CREDENTIAL", err.Error())
	case stderrors.Is(err, biz.ErrDuplicate):
		return kerrors.Conflict("DUPLICATE", err.Error())
	case stderrors.Is(err, biz.ErrRateLimited):
		return kerrors.New(429, "RATE_LIMITED", err.Error())
	case stderrors.Is(err, biz.ErrConflict), stderrors.Is(err, biz.ErrIdempotentConflict):
		return kerrors.Conflict("CONFLICT", err.Error())
	default:
		return err
	}
}
