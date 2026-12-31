# syntax=docker/dockerfile:1
FROM golang:1.23-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG TARGETOS TARGETARCH
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /out/aitia ./cmd/aitia

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/aitia /aitia
EXPOSE 8080 9090
USER nonroot:nonroot
ENTRYPOINT ["/aitia"]
