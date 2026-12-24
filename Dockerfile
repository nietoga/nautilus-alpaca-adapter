FROM python:3.14-slim AS lock
WORKDIR /build
COPY pyproject.toml uv.lock ./
RUN pip install --no-cache-dir uv==0.12.5 && uv export --locked --no-default-groups --no-emit-project --offline -o requirements.txt

FROM python:3.14-slim
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 ALPACA_STATE_DIR=/app/state
COPY --from=lock /build/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir --require-hashes -r /tmp/requirements.txt
COPY pyproject.toml README.md LICENSE ./
COPY src/alpaca_adapter ./src/alpaca_adapter
COPY configs/*.toml ./configs/
RUN pip install --no-cache-dir --no-deps . && pip check && useradd -u 10001 -m trader && mkdir state data results && chown trader state data results
USER trader
HEALTHCHECK --interval=30s --timeout=5s CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8787/health',timeout=3)"
ENTRYPOINT ["nautilus-alpaca"]
CMD ["run", "--config", "configs/sandbox.toml"]
