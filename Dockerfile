FROM python:3.12-slim AS builder

ENV MALLOC_ARENA_MAX=2

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir --progress-bar off -r requirements.txt

FROM python:3.12-slim

WORKDIR /app

ENV MAX2TG_HOLD_ON_AUTH_FAILURE=1

COPY --from=builder /usr/local/lib/python3.12/site-packages/ /usr/local/lib/python3.12/site-packages/

COPY . .

CMD ["python", "-m", "app.main"]
