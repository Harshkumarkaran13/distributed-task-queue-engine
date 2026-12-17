FROM golang:1.27.5-alpine AS build

RUN apk add --no-cache ca-certificates
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/api ./cmd/api \
    && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/worker ./cmd/worker \
    && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/token ./cmd/token \
    && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/taskctl ./cmd/taskctl

FROM alpine:3.22
RUN apk add --no-cache ca-certificates && addgroup -S taskqueue && adduser -S -G taskqueue taskqueue
WORKDIR /app
COPY --from=build /out/ /app/
USER taskqueue
EXPOSE 9090 9091 9092
ENTRYPOINT ["/app/api"]
