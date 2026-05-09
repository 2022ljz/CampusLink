package service

import (
	"context"

	"campuslink/internal/pkg/auth"

	kerrors "github.com/go-kratos/kratos/v2/errors"
)

func requireSameUser(ctx context.Context, requestUserID int64) error {
	if requestUserID == 0 {
		return nil
	}
	tokenUserID, ok := auth.UserID(ctx)
	if !ok {
		return nil
	}
	if tokenUserID != requestUserID {
		return kerrors.Forbidden("FORBIDDEN", "token user_id does not match request user_id")
	}
	return nil
}

func adminID(ctx context.Context, requestAdminID int64) int64 {
	if requestAdminID != 0 {
		return requestAdminID
	}
	if tokenUserID, ok := auth.UserID(ctx); ok {
		return tokenUserID
	}
	return 0
}
