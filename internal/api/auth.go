package api

import (
	"context"
	"strings"

	"github.com/harshk/taskqueue/internal/auth"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type subjectKey struct{}

func SubjectFromContext(ctx context.Context) string {
	value, _ := ctx.Value(subjectKey{}).(string)
	return value
}

func JWTInterceptor(secret []byte) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		md, ok := metadata.FromIncomingContext(ctx)
		if !ok {
			return nil, status.Error(codes.Unauthenticated, "bearer token is required")
		}
		values := md.Get("authorization")
		if len(values) != 1 {
			return nil, status.Error(codes.Unauthenticated, "bearer token is required")
		}
		parts := strings.Fields(values[0])
		if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
			return nil, status.Error(codes.Unauthenticated, "authorization must use Bearer scheme")
		}
		subject, err := auth.Validate(secret, parts[1])
		if err != nil {
			return nil, status.Error(codes.Unauthenticated, "invalid bearer token")
		}
		return handler(context.WithValue(ctx, subjectKey{}, subject), req)
	}
}
