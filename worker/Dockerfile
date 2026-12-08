FROM python:3.11-slim
WORKDIR /app
RUN pip install --no-cache-dir redis==5.0.8 asyncpg==0.29.0
COPY processor.py .
CMD ["python", "-u", "processor.py"]
