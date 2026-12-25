# One image for the platform's Python services (capture, normalizer, sink); compose picks
# the module. It builds the same on amd64 and arm64.
FROM python:3.12-slim-bookworm

COPY --from=ghcr.io/astral-sh/uv:0.11.32 /uv /bin/uv

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    PYTHONUNBUFFERED=1

WORKDIR /app

# Dependencies first, so code changes don't reinstall them.
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project

# pyproject.toml names the README. Its text stays out, or every edit would be a new image
RUN touch README.md
COPY src ./src
RUN uv sync --frozen --no-dev --no-editable

RUN useradd --system --uid 10001 --no-create-home pmrt \
    && mkdir -p /var/lib/pmrt && chown pmrt /var/lib/pmrt  # the normalizer's checkpoint lives here
USER pmrt

ENV PATH="/app/.venv/bin:$PATH"
EXPOSE 9108 9109 9110
ENTRYPOINT ["python", "-m"]
CMD ["pmrt.capture"]
