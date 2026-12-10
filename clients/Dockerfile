FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

# 并发客户端与端到端验收脚本均只使用 Python 标准库
COPY client.py /app/client.py
COPY scenario.py /app/scenario.py

# 默认运行持续并发负载；一次性验收用：
#   docker compose run --rm clients python /app/scenario.py
CMD ["python", "/app/client.py"]
