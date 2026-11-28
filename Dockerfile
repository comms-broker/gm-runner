# syntax=docker/dockerfile:1
FROM golang:1.27@sha256:5f1b98fa02fe396ebce2a0227a0e08309e11792915b9dd2e1f71053d7e7e6666 AS build
ARG VERSION=dev
ARG REVISION=
WORKDIR /src
ENV CGO_ENABLED=0 GOFLAGS=-mod=readonly GOTOOLCHAIN=local
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY . .
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    go build -trimpath -buildvcs=false \
    -ldflags "-s -w -X github.com/comms-broker/gm-runner/internal/buildinfo.Version=${VERSION} -X github.com/comms-broker/gm-runner/internal/buildinfo.Commit=${REVISION}" \
    -o /out/gm-runner ./cmd/gm-runner

FROM gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5
ARG VERSION=dev
ARG REVISION=
LABEL org.opencontainers.image.title="gm-runner" \
      org.opencontainers.image.description="Google Messages session runner of comms.broker" \
      org.opencontainers.image.source="https://github.com/comms-broker/gm-runner" \
      org.opencontainers.image.licenses="AGPL-3.0-or-later" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${REVISION}"
COPY --from=build /out/gm-runner /gm-runner
COPY LICENSE NOTICE /licenses/
USER 65532:65532
EXPOSE 7443 9090
HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 CMD ["/gm-runner", "healthcheck"]
ENTRYPOINT ["/gm-runner"]
