FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# 仅依赖 psycopg（binary 自带 libpq）；队列使用标准库自研 RESP 客户端，无需 redis 包
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY quota/ /app/quota/

EXPOSE 8080

# 容器内健康检查（compose healthcheck 也可直接调用）
HEALTHCHECK --interval=3s --timeout=5s --start-period=15s --retries=30 \
    CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8080/api/health', timeout=3).status==200 else 1)"

CMD ["python", "-m", "quota.main"]
