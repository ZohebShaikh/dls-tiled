# The upstream tiled release that the runtime image extends
ARG TILED_VERSION=0.2.23

# The devcontainer should use the developer target and run as root with podman
# or docker with user namespaces.
FROM ghcr.io/diamondlightsource/ubuntu-devcontainer:resolute AS developer

# Add any system dependencies for the developer/build environment here
RUN apt-get update -y && apt-get install -y --no-install-recommends \
    graphviz \
    && apt-get dist-clean

FROM ghcr.io/bluesky/tiled:${TILED_VERSION} AS upstream

# The build stage makes a wheel of the plugins, and one of tiled itself
FROM developer AS build
ARG TILED_VERSION

# The release plus the access policy hooks dls_tiled.policy needs. Keep in step
# with tool.uv.sources in pyproject.toml, and drop this once they are released.
ARG TILED_REF=7201886b749c595698664400e5e1ecccbf80967f
ADD https://github.com/ZohebShaikh/tiled.git#${TILED_REF} /tiled
# The web UI is the release's own, rather than built again
COPY --from=upstream /app/share/tiled/ui /tiled/share/tiled/ui
RUN TILED_BUILD_SKIP_UI=1 SETUPTOOLS_SCM_PRETEND_VERSION=${TILED_VERSION}+dls.1 \
    uv build --wheel --out-dir /dist /tiled

WORKDIR /app
COPY . /app
RUN uv build --wheel --out-dir /dist

# The runtime stage is the upstream tiled image with the plugins added to its venv
FROM upstream AS runtime
ARG TILED_VERSION

USER root
RUN --mount=from=ghcr.io/astral-sh/uv:0.13,source=/uv,target=/bin/uv \
    --mount=from=build,source=/dist,target=/dist \
    uv pip install --python /app/bin/python --no-cache /dist/*.whl \
    && chown -R app:app /app
USER app

# Logging config that also shows the plugin loggers: use with
# tiled serve config ... --log-config /deploy/log_config.yml
COPY log_config.yml /deploy/log_config.yml

# Check the plugins import, that tiled is the one built above and has its web UI
RUN python -c "import dls_tiled.visr, dls_tiled.policy, tiled; \
assert tiled.__version__ == '${TILED_VERSION}+dls.1', tiled.__version__" \
    && test -f /app/share/tiled/ui/index.html
