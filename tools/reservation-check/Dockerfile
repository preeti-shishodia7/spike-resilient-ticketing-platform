# Built from the repository root: the tool imports internal/inventory.
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download github.com/redis/go-redis/v9 golang.org/x/sync
COPY internal ./internal
COPY tools/reservation-check ./tools/reservation-check
RUN CGO_ENABLED=0 go build -o /out/api ./tools/reservation-check && \
    CGO_ENABLED=0 go build -o /out/loadtest ./tools/reservation-check/loadtest

FROM alpine:3.22
COPY --from=build /out/ /usr/local/bin/
USER 65534
CMD ["api"]
