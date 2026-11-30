# Superset com o driver do DuckDB. A versão do DuckDB é a mesma que monta o pi6.duckdb no Colab.
FROM apache/superset:6.0.0
USER root
RUN uv pip install --python /app/.venv/bin/python --no-cache duckdb==1.3.2 duckdb-engine==0.17.0
USER superset
