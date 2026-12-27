FROM golang:1.26-alpine AS source
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY docs/ docs/
COPY internal/ internal/

FROM source AS build
ARG SERVICE=gateway
COPY services/${SERVICE}/ services/${SERVICE}/
RUN --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -o /out/service ./services/${SERVICE}

# Every operator command in cmd/, with the migrations at the paths that migrate
# reads, relative to its working directory.
FROM source AS build-tools
COPY services/ services/
COPY cmd/ cmd/
RUN --mount=type=cache,target=/root/.cache/go-build \
    mkdir /out && CGO_ENABLED=0 go build -trimpath -o /out/ ./cmd/...
RUN mkdir /migrations && tar -cf - services/*/db/migrations | tar -xf - -C /migrations

FROM alpine:3.23 AS tools
WORKDIR /blinkut
COPY --from=build-tools /migrations/ ./
COPY --from=build-tools /out/ /usr/local/bin/
USER 65532:65532

# Last, so that it is the default.
FROM alpine:3.23 AS service
COPY --from=build /out/service /usr/local/bin/service
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/service"]
