package rpclog

import (
	"context"
	"strings"
	"time"

	"campuslink/internal/pkg/trace"

	kerrors "github.com/go-kratos/kratos/v2/errors"
	"github.com/go-kratos/kratos/v2/log"
	"github.com/go-kratos/kratos/v2/middleware"
	"github.com/go-kratos/kratos/v2/transport"
)

func Client(caller string, logger log.Logger) middleware.Middleware {
	return func(next middleware.Handler) middleware.Handler {
		return func(ctx context.Context, req any) (any, error) {
			start := time.Now()
			operation := ""
			if tr, ok := transport.FromClientContext(ctx); ok {
				operation = tr.Operation()
			}
			reply, err := next(ctx, req)
			callee, method := splitOperation(operation)
			reason := ""
			if se := kerrors.FromError(err); se != nil {
				reason = se.Reason
			}
			log.NewHelper(log.WithContext(ctx, logger)).Infow(
				"caller_service", caller,
				"callee_service", callee,
				"grpc_method", method,
				"latency", time.Since(start).String(),
				"error", errorString(err),
				"reason", reason,
				"trace_id", trace.FromContext(ctx),
			)
			return reply, err
		}
	}
}

func splitOperation(operation string) (string, string) {
	operation = strings.TrimPrefix(operation, "/")
	parts := strings.Split(operation, "/")
	if len(parts) != 2 {
		return "", operation
	}
	return parts[0], parts[1]
}

func errorString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
