package auth

import (
	"context"
	"strings"

	kerrors "github.com/go-kratos/kratos/v2/errors"
	"github.com/go-kratos/kratos/v2/middleware"
	"github.com/go-kratos/kratos/v2/transport"
)

type userIDKey struct{}
type roleKey struct{}

type MiddlewareOption struct {
	Required bool
}

func Server(manager *Manager, opt MiddlewareOption) middleware.Middleware {
	public := map[string]struct{}{
		"Register": {},
		"Login":    {},
	}
	return func(next middleware.Handler) middleware.Handler {
		return func(ctx context.Context, req any) (any, error) {
			token := bearerToken(ctx)
			if token == "" {
				if requiresAdmin(ctx) {
					return nil, kerrors.Unauthorized("UNAUTHORIZED", "missing bearer token")
				}
				if opt.Required && !isPublicOperation(ctx, public) {
					return nil, kerrors.Unauthorized("UNAUTHORIZED", "missing bearer token")
				}
				return next(ctx, req)
			}
			claims, err := manager.Parse(token)
			if err != nil || claims.Type != "access" {
				return nil, kerrors.Unauthorized("UNAUTHORIZED", "invalid bearer token")
			}
			if requiresAdmin(ctx) && claims.Role != "admin" {
				return nil, kerrors.Forbidden("FORBIDDEN", "admin role required")
			}
			ctx = context.WithValue(ctx, userIDKey{}, claims.UserID)
			ctx = context.WithValue(ctx, roleKey{}, claims.Role)
			return next(ctx, req)
		}
	}
}

func UserID(ctx context.Context) (int64, bool) {
	id, ok := ctx.Value(userIDKey{}).(int64)
	return id, ok
}

func Role(ctx context.Context) string {
	role, _ := ctx.Value(roleKey{}).(string)
	if role == "" {
		return "user"
	}
	return role
}

func IsAdmin(ctx context.Context) bool {
	return Role(ctx) == "admin"
}

func bearerToken(ctx context.Context) string {
	if tr, ok := transport.FromServerContext(ctx); ok {
		header := tr.RequestHeader().Get("authorization")
		if header == "" {
			header = tr.RequestHeader().Get("Authorization")
		}
		parts := strings.Fields(header)
		if len(parts) == 2 && strings.EqualFold(parts[0], "bearer") {
			return parts[1]
		}
	}
	return ""
}

func isPublicOperation(ctx context.Context, public map[string]struct{}) bool {
	tr, ok := transport.FromServerContext(ctx)
	if !ok {
		return false
	}
	op := tr.Operation()
	for name := range public {
		if strings.HasSuffix(op, "/"+name) {
			return true
		}
	}
	return false
}

func requiresAdmin(ctx context.Context) bool {
	tr, ok := transport.FromServerContext(ctx)
	if !ok {
		return false
	}
	if strings.Contains(strings.ToLower(tr.Operation()), "admin") {
		return true
	}
	path := tr.RequestHeader().Get(":path")
	return strings.HasPrefix(path, "/v1/admin/")
}
