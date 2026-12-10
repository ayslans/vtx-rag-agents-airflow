FROM golang:alpine AS builder
RUN apk add --no-cache git
WORKDIR /src
RUN git clone --depth 1 https://github.com/minio/minio.git . && \
    CGO_ENABLED=0 GOTOOLCHAIN=auto go build -p 2 -trimpath -ldflags="-s -w" -o /minio .

FROM alpine:3.21
RUN apk add --no-cache ca-certificates curl
COPY --from=builder /minio /usr/local/bin/minio
EXPOSE 9000 9001
ENTRYPOINT ["minio"]
