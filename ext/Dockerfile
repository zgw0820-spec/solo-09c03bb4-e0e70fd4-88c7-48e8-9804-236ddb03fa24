FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=/app

WORKDIR /app

# 模拟分机仅用标准库 + 共享 sipkit
COPY sipkit /app/sipkit
COPY ext/sim_extension.py /app/sim_extension.py

EXPOSE 8080
EXPOSE 5060/udp

CMD ["python", "/app/sim_extension.py"]
