# Dashboards (Apache Superset)

Superset 6.0.0 em Docker, com DuckDB 1.3.2 (a versão que monta o `pi6.duckdb` no Colab). Lê a pasta `PI6_processado/` em modo somente leitura.

## Como rodar

1. Baixe e descompacte o `PI6_processado.zip` dos Releases em `data/` (cerca de 130 MB; passo a passo em [Como rodar](../README.md#como-rodar)). Também serve a pasta do Drive.
2. Nesta pasta, copie `.env.example` para `.env` e preencha a chave e a senha do administrador. A pasta dos dados já vem como `../data/PI6_processado`; troque se descompactou em outro lugar.
3. Suba:

   ```bash
   docker compose up -d --build
   ```

4. Abra <http://localhost:8088/superset/dashboard/pi6/> e entre com o usuário e a senha do `.env`.

Na primeira vez, o serviço `init` cria o administrador e importa os dashboards de `export/`. O Superset só atende na própria máquina (`127.0.0.1`). O fundo do mapa vem do OpenStreetMap e precisa de internet.

## O que tem no dashboard

| Aba | Conteúdo | Views |
| --- | --- | --- |
| Índice | mapa dos 96 distritos, ranking com os 4 componentes, resumo por região | `v_indice` |
| Dias de evento | números do critério D, série diária, CHI por ano, 15 piores dias | `v_dia` |
| Distrito e ano | horas sem energia por consumidor, região × ano, preparo, tabela por distrito | `v_distrito_ano` |

Os filtros de região, subprefeitura e distrito valem para as abas Índice e Distrito e ano (os dados de dia são da cidade inteira).

Na aba Distrito e ano, os gráficos por ano e região somam o CHI e dividem pelos consumidores; a tabela por distrito usa a média anual simples, a mesma do índice.

## Dados novos

Baixe de novo a pasta e limpe o cache (as consultas ficam guardadas por 1 dia):

```bash
docker compose exec superset rm -rf /app/superset_home/cache/dados
docker compose restart superset
```

## Mudar o dashboard

1. Edite na tela do Superset. Não apague e recrie gráficos: o identificador (`uuid`) muda e o antigo sobra em quem já importou.
2. Em Dashboards, use **Export** e extraia o `.zip` em `export/`, sem a pasta de cima.
3. Faça o commit. Quem já tem o Superset no ar aplica com `REIMPORTAR=1` (sobrescreve o que foi editado na tela):

   ```bash
   docker compose run --rm -e REIMPORTAR=1 init
   ```

Para recomeçar do zero: `docker compose down -v`.

## Por que `working_dir: /dados`

As views leem os parquets por caminho relativo. No DuckDB 1.3.2, `file_search_path` não pode ser passado na configuração da conexão. Rodando a partir da pasta dos dados, os caminhos funcionam em qualquer conexão.
