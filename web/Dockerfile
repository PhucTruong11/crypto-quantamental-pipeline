FROM node:24-bookworm-slim AS frontend
WORKDIR /frontend
COPY web/frontend/package.json web/frontend/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY web/frontend/ ./
RUN npm run build

FROM python:3.13-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY web/backend/requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt
COPY dashboard/data.py dashboard/
COPY infra/runtime/db.py infra/runtime/
COPY web/backend/main.py web/backend/
COPY web/backend/harness/ web/backend/harness/
COPY --from=frontend /frontend/dist/ web/frontend/dist/
USER 10001:10001
EXPOSE 8000
CMD ["python", "-m", "uvicorn", "web.backend.main:app", "--host", "0.0.0.0", "--port", "8000"]
