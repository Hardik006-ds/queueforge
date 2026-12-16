FROM python:3.12-slim

# Show logs immediately, and do not write .pyc files into the mounted source folder
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

COPY pyproject.toml ./
COPY src ./src

# -e (editable) makes Python import from /app/src directly,
# so the src folder that Compose mounts there is the code that runs.
# [dev] adds pytest, so the tests can run in this same image.
RUN pip install --no-cache-dir -e ".[dev]"

# Copied last, so changing a test does not reinstall every library
COPY tests ./tests

EXPOSE 8000
CMD ["uvicorn", "queueforge.api:app", "--host", "0.0.0.0", "--port", "8000"]
