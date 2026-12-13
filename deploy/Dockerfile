# One image with every binary; each deployment picks its command. Build context: the
# repository root (`make up` uses Dockerfile.prebuilt instead when Go is installed).
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
COPY tools ./tools
# Services in cmd/; local tooling (emulator, load generator, in-cluster Git server) in tools/.
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/... ./tools/emulator ./tools/loadgen ./tools/gitserver

FROM alpine:3.22
# git is used only by the gitserver (Argo CD's in-cluster repo).
RUN apk add --no-cache git git-daemon ca-certificates
COPY --from=build /out/ /usr/local/bin/
USER 65534
