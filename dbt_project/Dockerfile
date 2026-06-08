FROM python:3.11-slim

RUN apt-get update && \
    apt-get install -y --no-install-recommends git && \
    rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir dbt-duckdb==1.9.*

RUN useradd -m dbtuser

USER dbtuser

WORKDIR /dbt

COPY --chown=dbtuser:dbtuser . /dbt/

RUN dbt deps --profiles-dir /dbt

ENTRYPOINT ["dbt"]
CMD ["run", "--profiles-dir", "/dbt"]
