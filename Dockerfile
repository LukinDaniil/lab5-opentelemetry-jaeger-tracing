FROM python:3.14-slim AS base

ENV PYTHONUNBUFFERED=1
WORKDIR /app

COPY requirements.txt .
RUN python -m pip install --no-cache-dir -r requirements.txt

COPY gateway.py requests_service.py equipment_service.py equipment_catalog.py messaging.py tracing.py ./

FROM base AS client
COPY generated/equipment_client.py .
ENTRYPOINT ["python", "equipment_client.py"]

FROM base AS tests
COPY requirements-test.txt .
RUN python -m pip install --no-cache-dir -r requirements-test.txt
COPY tests ./tests
CMD ["python", "-m", "pytest", "-v"]

FROM base AS app
EXPOSE 8080
CMD ["python", "gateway.py"]
