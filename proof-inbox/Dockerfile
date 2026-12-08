FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /srv

COPY requirements.txt .
RUN pip install -r requirements.txt

COPY app ./app
COPY examples ./examples

# 容器内需要 inotify（内核能力默认即有）；排障/健康检查用工具一并装上
RUN apt-get update \
    && apt-get install -y --no-install-recommends strace procps curl \
    && chmod +x /srv/examples/*.sh \
    && rm -rf /var/lib/apt/lists/*

EXPOSE 8000
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
