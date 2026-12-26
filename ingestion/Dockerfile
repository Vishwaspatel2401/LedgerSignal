# Builds the ingestion service and the nightly demo job.
FROM golang:1.27-alpine AS build
WORKDIR /src
# Modules first, so a code change doesn't download them again.
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/ . ./cmd/demo-day

FROM alpine:3.22
RUN adduser -D -H app
USER app
COPY --from=build /out/ /usr/local/bin/
CMD ["ingestion"]
