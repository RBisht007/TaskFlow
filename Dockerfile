FROM python:3.12-slim AS build

WORKDIR /build
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip wheel --no-cache-dir --no-deps --wheel-dir /wheels .

FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

RUN groupadd --system taskflow \
    && useradd --system --gid taskflow --create-home taskflow

WORKDIR /app
COPY --from=build /wheels /wheels
RUN pip install --no-cache-dir /wheels/*.whl \
    && rm -rf /wheels
COPY alembic.ini ./
COPY migrations ./migrations

USER taskflow
EXPOSE 8000 9100
ENTRYPOINT ["python", "-m", "taskflow.service"]
CMD ["api"]
