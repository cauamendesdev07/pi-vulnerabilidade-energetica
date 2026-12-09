# Dados

Nenhum dado fica no Git. Esta pasta existe só para documentar onde eles estão.

## Originais (camada RAW) — Google Drive, `PI6/`

Baixados manualmente das fontes públicas (ANEEL, INMET, GeoSampa). **Os scripts só leem desta pasta, nunca alteram.**

```
PI6/
├── Energia/Aneel/              interrupções, ocorrências emergenciais, DEC/FEC, BDGD (Enel_SP_390_*.gdb.zip)
├── Clima/INMET/                históricos anuais (AAAA.zip)
├── Infraestrutura e Cidade/    GeoSampa (distritos, Defesa Civil, IPVS, favelas, subprefeituras), SampaNews
└── Reclamação e Percepção/     Ouvidoria ANEEL
```

## Tratados — Google Drive, `PI6_processado/` (e zip nos Releases do GitHub)

Para rodar na máquina, descompacte o `PI6_processado.zip` dos [Releases](https://github.com/cauamendesdev07/pi-vulnerabilidade-energetica/releases) aqui, em `data/PI6_processado/` (fica fora do Git). Passo a passo em [Como rodar](../README.md#como-rodar).

Gerados pelos ETLs (notebook 02) e pelo banco (notebook 03).

```
PI6_processado/
├── Energia/ANEEL/
│   ├── conjuntos_enelsp.parquet          conjuntos da Enel SP (GeoParquet)          ETL 01
│   ├── conjunto_distrito.parquet         ponte conjunto × distrito (peso = área)     ETL 01
│   ├── alimentador_distrito.parquet      ponte alimentador × distrito (consumidores) ETL 01b
│   ├── rede_distrito.parquet             indicadores de rede por distrito            ETL 01b
│   ├── interrupcoes_enelsp_sp.parquet    interrupções na capital, 2018–2025          ETL 02
│   ├── ocorrencias_enelsp_sp.parquet     ocorrências emergenciais                    ETL 07
│   ├── ocorrencias_diaria_sp.parquet     ocorrências por dia                         ETL 07
│   └── dec_fec_enelsp.parquet            DEC/FEC oficiais 2018–2019                  ETL 08
├── Clima/INMET/
│   ├── inmet_horario_sp.parquet          A701 e A771, hora local                     ETL 04
│   └── inmet_diario_sp.parquet           por dia, mais a linha CIDADE                ETL 04
├── Infraestrutura-Cidade/GEOSAMPA/
│   ├── distritos.parquet                 96 distritos (GeoParquet)                   ETL 01
│   ├── distritos_geojson.parquet         contorno em GeoJSON para os mapas           montar_banco
│   ├── setores_censitarios.parquet       IPVS por setor                              ETL 03
│   ├── distrito_social.parquet           população, IPVS, favelas por distrito       ETL 03
│   ├── subprefeituras.parquet                                                         ETL 03
│   └── ocorrencias_defesa_civil.parquet  quedas de árvore e outras ocorrências       ETL 05
├── Reclamacao-Percepcao/ANEEL/
│   ├── ouvidoria_enelsp_sp.parquet                                                   ETL 06
│   └── ouvidoria_diaria_sp.parquet                                                   ETL 06
├── pi6.duckdb                            só views sobre os parquets (caminho relativo)
└── _controle/                            relatórios .txt, manifesto_processados.csv, indice_distritos.csv
```

O `pi6.duckdb` não guarda dados. Quem abre informa onde a pasta está:

```sql
SET file_search_path = 'C:/caminho/para/PI6_processado';
```

O `_controle/manifesto_processados.csv` traz o SHA-256 e o número de linhas de cada parquet, para saber o que mudou desde a última cópia.
