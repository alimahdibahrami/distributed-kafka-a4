FROM python:3.12.12-slim-bookworm
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONPATH=/app/source
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir --only-binary=:all: -r requirements.txt
COPY source/ source/
COPY database/ database/
USER 10001:10001
EXPOSE 8080
ENTRYPOINT ["python", "-m", "a4.service"]
