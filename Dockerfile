FROM python:3.13-slim
WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir . && useradd --system --uid 10001 gateway
USER gateway
ENV TAIQ_GATEWAY_PORT=8088 TAIQ_GATEWAY_GRPC_PORT=8089
EXPOSE 8088 8089
CMD ["uvicorn", "taiq_local_gw.app:app", "--host", "0.0.0.0", "--port", "8088"]
