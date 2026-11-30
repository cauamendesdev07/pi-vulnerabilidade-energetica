# Dashboards (Apache Superset)

**Estado: não iniciado.** Próxima etapa do projeto.

Plano (sugerido):

- Superset em Docker Desktop no Windows (WSL2), com `duckdb-engine` e DuckDB ≥ 1.3.2.
- A pasta `PI6_processado/` montada no container; a conexão abre o `pi6.duckdb` em modo leitura com `file_search_path` apontando para essa pasta.
- Primeiros painéis:
  - mapa dos distritos pelo índice (`v_indice`: `indice`, `posicao`, `classe`, `geojson`);
  - série diária da cidade com os dias de evento marcados (`v_dia`);
  - indicadores por distrito e ano (`v_distrito_ano`, `v_distrito_resumo`).

Os arquivos do `docker-compose` e as exportações dos dashboards vão ficar nesta pasta.
