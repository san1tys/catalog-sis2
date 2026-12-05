# SIS #4: образ API для Kubernetes. Сборка: docker build -t catalog-api:sis4 .
FROM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY gen ./gen
COPY internal ./internal
COPY cmd ./cmd
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/server ./cmd/server

# distroless/static: без shell и пакетного менеджера, пользователь nonroot (65532).
# USER задан числом: при runAsNonRoot kubelet не может проверить имя ("nonroot")
# и не запустит контейнер (CreateContainerConfigError).
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/server /server
EXPOSE 8080 50051
USER 65532:65532
# exec-форма: процесс — PID 1 и сам получает SIGTERM.
ENTRYPOINT ["/server"]
CMD ["-http-addr", "0.0.0.0:8080", "-grpc-addr", "0.0.0.0:50051"]
