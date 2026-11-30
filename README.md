# PI 6 — Vulnerabilidade a interrupções de energia em São Paulo

Projeto Integrador 6. **Pergunta:** quais regiões de São Paulo apresentam maior vulnerabilidade a interrupções de energia durante eventos climáticos extremos?

O projeto cruza interrupções e atendimentos de emergência da Enel SP (ANEEL), chuva e vento (INMET), quedas de árvore (Defesa Civil/GeoSampa), rede elétrica (BDGD) e vulnerabilidade social (IPVS), por distrito, de 2018 a 2025. O resultado é um índice de vulnerabilidade para os 96 distritos.

> Os resultados descrevem associações entre distritos e dias, não causa.

## Resultado principal

**Os distritos mais vulneráveis estão no sul e no oeste da cidade.** Os 5 primeiros são Vila Andrade, Vila Sônia, Campo Limpo, Capão Redondo e Morumbi. Os menos vulneráveis são Bela Vista, República, Sé, Ponte Rasa e São Miguel.

Os dias de evento climático extremo e os dias seguintes a eles (4,9% dos dias) concentram 41% das horas sem energia do período. Detalhes em [docs/resultados.md](docs/resultados.md).

## Arquitetura

```
Fontes públicas ─▶ Google Drive PI6/ (originais, nunca alterados)
                ─▶ Google Colab: ETLs (Polars, PyArrow, GeoPandas)
                ─▶ Google Drive PI6_processado/ (parquets)
                ─▶ pi6.duckdb (só views sobre os parquets, regras em sql/)
                ─▶ cópia na máquina ─▶ Apache Superset (Docker)
```

- **Código** no GitHub (este repositório). **Dados** no Google Drive, fora do Git.
- Os ETLs rodam no **Google Colab**. Os notebooks só chamam os scripts de `src/pi6/`.
- O `pi6.duckdb` não guarda dados: as views leem os parquets por caminho relativo. Quem abre informa a pasta com `SET file_search_path`.

## Estrutura

```
├── src/pi6/
│   ├── config.py           caminhos (variáveis de ambiente ou padrão do Colab), período, regra da BDGD
│   ├── relatorio.py        relatório de execução (tela + .txt em _controle/)
│   ├── collection/         download do GeoSampa, inventário, perfis e testes dos originais
│   ├── processing/         ETLs 01 a 08
│   ├── database/           montagem do pi6.duckdb e conexão
│   ├── analysis/           conferências, análises por distrito, sensibilidade, índice
│   └── storage/            scripts do R2 (arquivados, fora do fluxo desde a decisão 16)
├── sql/                    views do DuckDB: limpeza, rateio, dia de evento, distrito, índice
├── notebooks/              01 coleta e diagnóstico · 02 ETL · 03 banco e análises
├── dashboards/             Superset em Docker e export dos dashboards
├── docs/                   metodologia, decisões, resultados
├── tests/                  testes (pytest)
└── data/                   vazio no Git; README explica onde estão os dados
```

## Como rodar (Google Colab)

1. Abra um notebook de `notebooks/` no Colab: **Arquivo → Abrir notebook → GitHub**, cole o endereço deste repositório.
2. Rode a preparação: ela monta o Drive, baixa o código e instala o pacote `pi6`.
3. Rode as etapas na ordem. Cada uma grava o relatório em `PI6_processado/_controle/`.

| Notebook | Quando rodar |
| --- | --- |
| `01_coleta_e_diagnostico` | Só quando chegam arquivos novos (inventário e perfis) |
| `02_etl` | Para refazer os parquets. Ordem: 01, 01b, 02, 03, …, 08 |
| `03_banco_e_analises` | Depois do 02, para montar o `pi6.duckdb` e gerar o índice |

Cada etapa também roda como módulo, por exemplo:

```bash
python -m pi6.processing.etl_02_interrupcoes
python -m pi6.database.montar_banco
python -m pi6.analysis.indice_vulnerabilidade
```

Os caminhos padrão são os do Colab (`/content/drive/MyDrive/PI6` e `/content/drive/MyDrive/PI6_processado`). Para outro lugar, defina `PI6_RAIZ` e `PI6_PROCESSADO` (veja `.env.example`).

## Dashboards

```bash
cd dashboards
cp .env.example .env    # preencha a pasta dos dados, a chave e a senha
docker compose up -d --build
```

Detalhes em [dashboards/README.md](dashboards/README.md).

## Desenvolvimento

```bash
pip install -e ".[dev]"
ruff check .
pytest
```

Os testes rodam também no GitHub Actions a cada envio (`.github/workflows/testes.yml`). Eles não usam dados reais.

Padrões:

- os originais nunca são alterados: os scripts só leem de `PI6_RAIZ`;
- credenciais nunca no código: variáveis de ambiente ou Secrets do Colab;
- regras de negócio do banco ficam em `sql/`, um arquivo por camada;
- cada script grava um relatório `.txt`, mesmo quando para com erro.

## Documentação

- [docs/metodologia.md](docs/metodologia.md): fontes, regras, critério de dia de evento e índice
- [docs/decisoes.md](docs/decisoes.md): registro das decisões 1 a 20
- [docs/resultados.md](docs/resultados.md): resultados da etapa 5
- [data/README.md](data/README.md): onde ficam os dados e o que cada parquet contém

## Fontes

ANEEL (interrupções, ocorrências emergenciais, DEC/FEC, BDGD da Enel SP, Ouvidoria), INMET (estações A701 Mirante de Santana e A771 Interlagos), Prefeitura de São Paulo / GeoSampa (distritos, ocorrências da Defesa Civil, IPVS do Censo 2022, favelas, subprefeituras). Todas são dados abertos públicos.
