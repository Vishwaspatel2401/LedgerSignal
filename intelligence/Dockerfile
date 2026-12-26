FROM python:3.14-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY requirements.lock .
RUN pip install --no-cache-dir --require-hashes -r requirements.lock
COPY . intelligence/
RUN useradd --no-create-home app
USER app
CMD ["uvicorn", "intelligence.main:app", "--host", "0.0.0.0", "--port", "8000"]
