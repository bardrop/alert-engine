FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/alert-engine .

FROM alpine:3
RUN apk add --no-cache ca-certificates
COPY --from=build /out/alert-engine /usr/local/bin/alert-engine
ENV PORT=8080 DB_PATH=/data/engine.db
EXPOSE 8080
ENTRYPOINT ["alert-engine"]
CMD ["serve"]
