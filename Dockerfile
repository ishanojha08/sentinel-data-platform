FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PIP_NO_CACHE_DIR=1
WORKDIR /app
COPY pyproject.toml README.md /app/
COPY src /app/src
COPY examples /app/examples
RUN python -m pip install --upgrade pip && python -m pip install ".[observability]" && \
    groupadd -g 10001 sentinel && useradd -u 10001 -g sentinel -s /usr/sbin/nologin sentinel && \
    mkdir -p /data/datasets /tmp/sentinel && chown -R sentinel:sentinel /data /tmp/sentinel
USER 10001:10001
EXPOSE 8000
CMD ["uvicorn", "sentinel_platform.api:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000"]
