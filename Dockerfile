# syntax=docker/dockerfile:1

FROM --platform=$BUILDPLATFORM golang:1.25 AS build

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .

ARG TARGETOS
ARG TARGETARCH

ENV CGO_ENABLED=0
ENV GOOS=$TARGETOS
ENV GOARCH=$TARGETARCH

RUN go build \
      -trimpath \
      -tags netgo,osusergo,static_build \
      -ldflags "-s -w -extldflags '-static'" \
      -o /out/dcp \
      .

FROM gcr.io/distroless/static-debian12 AS final

LABEL org.opencontainers.image.source=https://github.com/insights-gaming/dcp
LABEL org.opencontainers.image.description="Copy a large number of files between cloud storage locations across multiple servers (or your coworkers workstations)"
LABEL org.opencontainers.image.licenses=MIT

COPY --from=build /out/dcp /dcp

ENTRYPOINT ["/dcp"]
