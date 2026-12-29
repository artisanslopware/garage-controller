# syntax=docker/dockerfile:1

FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab

ARG BINARY_PATH
ARG TARGETARCH
ARG TAG
ARG REVISION=unknown
ARG CREATED=""

COPY --chmod=0555 ${BINARY_PATH}/${TARGETARCH}/garage-controller /usr/local/bin/garage-controller

USER 65532:65532

EXPOSE 8080 8081
ENTRYPOINT ["/usr/local/bin/garage-controller"]

LABEL org.opencontainers.image.source="https://github.com/artisanslopware/garage-controller" \
	org.opencontainers.image.title="garage-controller" \
	org.opencontainers.image.description="Declarative, GitOps-native Kubernetes controller for Garage" \
	org.opencontainers.image.licenses="MIT" \
	org.opencontainers.image.version="$TAG" \
	org.opencontainers.image.revision="$REVISION" \
	org.opencontainers.image.created="$CREATED"
