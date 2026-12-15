FROM python:3.12-slim

WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1

COPY pyproject.toml README.md ./
COPY busstream ./busstream
RUN pip install --no-cache-dir ".[kafka,redis]"

RUN useradd --create-home app
USER app

ENTRYPOINT ["python", "-m", "busstream.cli"]
CMD ["process"]
