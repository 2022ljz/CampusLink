package trace

import (
	"context"

	"campuslink/internal/pkg/event"

	"github.com/go-kratos/kratos/v2/middleware"
	"github.com/go-kratos/kratos/v2/transport"
	"github.com/google/uuid"
)

type contextKey struct{}

const Header = "x-trace-id"

func Server() middleware.Middleware {
	return func(next middleware.Handler) middleware.Handler {
		return func(ctx context.Context, req any) (any, error) {
			traceID := ""
			if tr, ok := transport.FromServerContext(ctx); ok {
				traceID = tr.RequestHeader().Get(Header)
			}
			if traceID == "" {
				traceID = uuid.NewString()
			}
			if tr, ok := transport.FromServerContext(ctx); ok && tr.ReplyHeader() != nil {
				tr.ReplyHeader().Set(Header, traceID)
			}
			return next(context.WithValue(ctx, contextKey{}, traceID), req)
		}
	}
}

func FromContext(ctx context.Context) string {
	v, _ := ctx.Value(contextKey{}).(string)
	return v
}

func Attach(ctx context.Context, e event.Envelope) event.Envelope {
	if e.TraceID == "" {
		e.TraceID = FromContext(ctx)
	}
	return e
}
