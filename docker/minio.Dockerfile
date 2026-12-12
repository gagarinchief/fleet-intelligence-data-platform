FROM golang:1.24.9-bookworm AS build
WORKDIR /build
RUN curl -fsSL --retry 4 https://codeload.github.com/minio/minio/tar.gz/9e49d5e7a648f00e26f2246f4dc28e6b07f8c84a | tar xz --strip-components=1
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -p 6 -trimpath -ldflags="-s -w" -o /bin/minio .
FROM python:3.11.11-slim-bookworm
COPY --from=build /bin/minio /usr/local/bin/
ENTRYPOINT ["minio","server","/data","--console-address",":9001"]
