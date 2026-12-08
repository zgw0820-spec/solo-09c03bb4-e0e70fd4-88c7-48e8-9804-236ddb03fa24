FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=/app

WORKDIR /app

# 先装依赖，利用层缓存
COPY web/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

# 共享 SIP 报文库与 FastAPI 应用
COPY sipkit /app/sipkit
COPY web/app /app/app

EXPOSE 8000
EXPOSE 5060/udp

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
