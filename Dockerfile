FROM python:3.13-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONPATH=/app DBT_SEND_ANONYMOUS_USAGE_STATS=false DBT_PROFILES_DIR=/app/dbt
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt && useradd --create-home --uid 10001 quant
COPY config/ /app/config/
COPY sql/ /app/sql/
COPY src/ /app/src/
COPY dashboard/ /app/dashboard/
COPY infra/runtime/ /app/
COPY dbt/ /app/dbt/
USER quant
ENTRYPOINT ["python", "/app/entrypoint.py"]
CMD ["python", "/app/check.py"]
