# SIS #4, локальный стенд: образ инструментов (seed, migrate, loadgen, catalog-events: lag и race) для Job/Pod внутри kind.
# Контекст сборки — bin/linux (бинарники linux/arm64 из make sis4-build-tools):
#   docker build -t catalog-tools:sis4 -f deploy/k8s/local/tools.Dockerfile bin/linux
# alpine (а не distroless): нужны sh и cat (результаты loadgen забираются через kubectl exec ... cat) и wget
# (busybox) для проверок изнутри кластера; tar и kubectl cp не используются.
FROM alpine:3.20
COPY seed migrate loadgen catalog-events /usr/local/bin/
USER 65532:65532
ENTRYPOINT []
