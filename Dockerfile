FROM golang:1.22-alpine AS build
WORKDIR /src
COPY go.mod ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/server ./cmd

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/server /server
COPY --from=build /src/cmd/build/config/config.json /cmd/build/config/config.json
EXPOSE 8080
USER nonroot:nonroot
ENTRYPOINT ["/server"]
