# Build a static binary, then ship it alone on a distroless base.
FROM golang:1.27-alpine@sha256:d2a2953d97dbb8118f3cb2bb1e6984f85449b4439aca1be3a0882f2df21af8c3 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /out/baton ./cmd/baton

FROM gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5
COPY --from=build /out/baton /baton
USER 65532:65532
EXPOSE 8080
HEALTHCHECK --interval=10s --timeout=4s CMD ["/baton", "healthcheck"]
ENTRYPOINT ["/baton"]
CMD ["server"]
