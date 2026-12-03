FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONPATH=/app/src
WORKDIR /app
COPY requirements.txt .
RUN python -m pip install --no-cache-dir -r requirements.txt \
    && groupadd --system queue && useradd --system --gid queue --no-create-home queue
COPY src/ src/
COPY migrations/ migrations/
USER queue
EXPOSE 8080
CMD ["uvicorn", "jobqueue.api:app", "--host", "0.0.0.0", "--port", "8080"]
