FROM golang:1.24-alpine AS build

WORKDIR /src
COPY go.mod ./
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/fdguard ./cmd/fdguard

FROM alpine:3.21

RUN addgroup -S fdguard && adduser -S -G fdguard fdguard
COPY --from=build /out/fdguard /usr/local/bin/fdguard
USER fdguard
EXPOSE 8080
ENTRYPOINT ["fdguard"]
