FROM golang:1.27.1-alpine@sha256:8a5910f31396cd4d89662f56c68b3ae31d374308270a1c3bd96672ee5ed43414 AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY cmd ./cmd
COPY engine ./engine
COPY internal ./internal
COPY management ./management
COPY protocol ./protocol
COPY profiles ./profiles
COPY recording ./recording
COPY scenario ./scenario
RUN CGO_ENABLED=0 go build -mod=readonly -trimpath -buildvcs=false -o /out/ ./cmd/...

FROM alpine:3.23.3@sha256:25109184c71bdad752c8312a8623239686a9a2071e8825f20acb8f2198c3f659
COPY --from=build /out/ /usr/local/bin/
RUN mkdir -p /var/lib/world-engine && touch /var/lib/world-engine/.keep && chown -R 65532:65532 /var/lib/world-engine
USER 65532:65532
EXPOSE 8080
CMD ["/usr/local/bin/worldd"]
