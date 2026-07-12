FROM python:3.12-slim

RUN pip install --no-cache-dir dbt-core==1.8.7 dbt-postgres==1.8.2

WORKDIR /dbt

EXPOSE 8080

CMD dbt docs generate --profiles-dir . 2>&1 && \
    echo "dbt docs generated, serving on :8080" && \
    python -m http.server 8080 --directory target
