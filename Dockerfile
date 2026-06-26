FROM golang:1.25-alpine AS builder
ARG SERVICE
WORKDIR /src
COPY go.mod ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /bin/service ./cmd/${SERVICE}

FROM gcr.io/distroless/static
COPY --from=builder /bin/service /bin/service
ENTRYPOINT ["/bin/service"]
