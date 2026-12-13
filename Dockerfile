FROM golang:1.24-alpine AS build

WORKDIR /src

COPY go.mod ./
COPY cmd/ ./cmd/
COPY internal/ ./internal/

RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/coordinator ./cmd/coordinator \
    && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/shard ./cmd/shard \
    && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/crawler-worker ./cmd/crawler-worker \
    && mkdir -p /app-data \
    && touch /app-data/.keep \
    && chown -R 65532:65532 /app-data

FROM gcr.io/distroless/static-debian12:nonroot

COPY --from=build --chown=65532:65532 /out/ /app/
COPY --from=build --chown=65532:65532 /app-data/ /data/

USER 65532:65532
WORKDIR /data

EXPOSE 8080 8081

CMD ["/app/coordinator", "-listen", "0.0.0.0:8080"]
