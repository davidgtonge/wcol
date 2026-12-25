# wcol-server in a container (docs/athena.md). From the repository's root:
#
#   docker build -f rust/wcol-server/Dockerfile -t wcol-server rust
FROM rust:1.94.0-slim-bookworm AS build
WORKDIR /rust
COPY . .
# In rust/, so that .cargo/config.toml's target CPU applies.
RUN --mount=type=cache,target=/usr/local/cargo/registry --mount=type=cache,target=/rust/target \
    cargo build --release --locked -p wcol-server && cp target/release/wcol-server /wcol-server

FROM debian:bookworm-slim
COPY --from=build /wcol-server /usr/local/bin/wcol-server
# By its number, as Kubernetes tells from no name that it is not root.
USER 10001:10001
# The block cache and the queries' spill files are under /tmp.
ENV WCOL_LISTEN=0.0.0.0:8080
EXPOSE 8080
# Bash asks, as the image has no curl.
HEALTHCHECK --interval=10s --timeout=5s --start-period=30s CMD ["bash", "-c", \
    "exec 3<>/dev/tcp/127.0.0.1/8080 && printf 'GET /health HTTP/1.1\\r\\nHost: localhost\\r\\nConnection: close\\r\\n\\r\\n' >&3 && grep -q '200 OK' <&3"]
ENTRYPOINT ["wcol-server"]
