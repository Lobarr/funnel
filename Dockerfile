FROM golang:1.27-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /out/funnel ./cmd/funnel

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=builder /out/funnel /funnel
EXPOSE 8080
ENTRYPOINT ["/funnel"]
CMD ["mcp", "--http", ":8080"]
