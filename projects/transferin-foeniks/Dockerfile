FROM python:3.12-slim

WORKDIR /app

COPY pyproject.toml ./
COPY src ./src
COPY fixtures.json ./

RUN python -m pip install --no-cache-dir .

EXPOSE 8000

CMD ["python", "-m", "transferin_foeniks.worker"]
