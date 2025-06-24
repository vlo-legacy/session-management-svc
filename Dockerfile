FROM golang:1.24 AS builder

WORKDIR /app

COPY . ./

RUN go mod download

RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -a -o ory-support main.go

FROM alpine:3

ARG SERVICE_VERSION
ENV SERVICE_VERSION=$SERVICE_VERSION

WORKDIR /app

COPY --from=builder /app/ory-support /app/ory-support

EXPOSE 4437

ENTRYPOINT [ "/app/ory-support" ]
