FROM python:3.12-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1
# build context is the repository root (shared/ is common code: events, outbox, consumer)
COPY services/notification-service/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY shared ./shared
COPY services/notification-service/main.py .
EXPOSE 8000
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
