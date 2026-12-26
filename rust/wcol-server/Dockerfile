# wcol-server in a container (docs/server.md). From the repository's root:
#
#   docker build -f rust/wcol-server/Dockerfile -t wcol-server rust
FROM rust:1.94.0-slim-bookworm AS build
WORKDIR /rust
COPY . .
# In rust/, so that .cargo/config.toml's target CPU applies.
RUN --mount=type=cache,target=/usr/local/cargo/registry --mount=type=cache,target=/rust/target \
    cargo build --release --locked -p wcol-server && cp target/release/wcol-server /wcol-server

# The C library and little else: no shell, and no packages to keep up to date.
FROM gcr.io/distroless/cc-debian12
COPY --from=build /wcol-server /usr/local/bin/wcol-server
# By its number, as Kubernetes tells from no name that it is not root.
USER 10001:10001
# The block cache and the queries' spill files are under /tmp.
ENV WCOL_LISTEN=0.0.0.0:8080
EXPOSE 8080
HEALTHCHECK --interval=10s --timeout=5s --start-period=30s CMD ["/usr/local/bin/wcol-server", "--health"]
ENTRYPOINT ["/usr/local/bin/wcol-server"]
