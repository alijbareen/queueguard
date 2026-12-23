FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
COPY migrations migrations
COPY cmd cmd
RUN CGO_ENABLED=0 go build -trimpath -o /queueguard ./cmd/queueguard
FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /queueguard /queueguard
USER 65532:65532
ENTRYPOINT ["/queueguard"]
