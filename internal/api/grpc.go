package api

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/structpb"
)

func RegisterTaskQueueServer(server grpc.ServiceRegistrar, implementation TaskQueueServer) {
	server.RegisterService(&taskQueueServiceDesc, implementation)
}

func submitJobHandler(server any, ctx context.Context, decode func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	request := new(structpb.Struct)
	if err := decode(request); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return server.(TaskQueueServer).SubmitJob(ctx, request)
	}
	info := &grpc.UnaryServerInfo{Server: server, FullMethod: "/taskqueue.v1.TaskQueue/SubmitJob"}
	handler := func(ctx context.Context, req any) (any, error) {
		return server.(TaskQueueServer).SubmitJob(ctx, req.(*structpb.Struct))
	}
	return interceptor(ctx, request, info, handler)
}

func getJobHandler(server any, ctx context.Context, decode func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	request := new(structpb.Struct)
	if err := decode(request); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return server.(TaskQueueServer).GetJob(ctx, request)
	}
	info := &grpc.UnaryServerInfo{Server: server, FullMethod: "/taskqueue.v1.TaskQueue/GetJob"}
	handler := func(ctx context.Context, req any) (any, error) {
		return server.(TaskQueueServer).GetJob(ctx, req.(*structpb.Struct))
	}
	return interceptor(ctx, request, info, handler)
}

func listJobsHandler(server any, ctx context.Context, decode func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	request := new(structpb.Struct)
	if err := decode(request); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return server.(TaskQueueServer).ListJobs(ctx, request)
	}
	info := &grpc.UnaryServerInfo{Server: server, FullMethod: "/taskqueue.v1.TaskQueue/ListJobs"}
	handler := func(ctx context.Context, req any) (any, error) {
		return server.(TaskQueueServer).ListJobs(ctx, req.(*structpb.Struct))
	}
	return interceptor(ctx, request, info, handler)
}

func cancelJobHandler(server any, ctx context.Context, decode func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	request := new(structpb.Struct)
	if err := decode(request); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return server.(TaskQueueServer).CancelJob(ctx, request)
	}
	info := &grpc.UnaryServerInfo{Server: server, FullMethod: "/taskqueue.v1.TaskQueue/CancelJob"}
	handler := func(ctx context.Context, req any) (any, error) {
		return server.(TaskQueueServer).CancelJob(ctx, req.(*structpb.Struct))
	}
	return interceptor(ctx, request, info, handler)
}

var taskQueueServiceDesc = grpc.ServiceDesc{
	ServiceName: "taskqueue.v1.TaskQueue",
	HandlerType: (*TaskQueueServer)(nil),
	Methods: []grpc.MethodDesc{
		{MethodName: "SubmitJob", Handler: submitJobHandler},
		{MethodName: "GetJob", Handler: getJobHandler},
		{MethodName: "ListJobs", Handler: listJobsHandler},
		{MethodName: "CancelJob", Handler: cancelJobHandler},
	},
	Metadata: "proto/taskqueue/v1/taskqueue.proto",
}
