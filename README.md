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

- **Código** no GitHub (este repositório). **Dados** no Google Drive, fora do Git; os tratados também vão em zip nos Releases.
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

## Como rodar

Na sua máquina dá para visualizar os resultados: as análises, o índice e o dashboard no Superset. Basta o zip dos dados tratados (cerca de 130 MB). Para refazer os dados a partir dos originais, use o Google Colab ([última seção](#refazer-os-dados-google-colab)).

| Para | Precisa |
| --- | --- |
| Análises e índice | Git, Python 3.12 (3.10 ou mais novo funciona), ~1 GB livre |
| Dashboard | Docker Desktop (Windows e macOS) ou Docker Engine com Compose (Linux), ~1 GB para a imagem, internet na primeira vez |

### 1. Código

```bash
git clone https://github.com/cauamendesdev07/pi-vulnerabilidade-energetica.git
cd pi-vulnerabilidade-energetica
```

### 2. Dados

Baixe `PI6_processado.zip` do Release [`dados-2026-11-30`](https://github.com/cauamendesdev07/pi-vulnerabilidade-energetica/releases/tag/dados-2026-11-30) e descompacte dentro de `data/`. A pasta `data/` fica fora do Git.

Linux e macOS:

```bash
curl -L -o data/PI6_processado.zip https://github.com/cauamendesdev07/pi-vulnerabilidade-energetica/releases/download/dados-2026-11-30/PI6_processado.zip
unzip data/PI6_processado.zip -d data/
```

Windows (PowerShell):

```powershell
curl.exe -L -o data\PI6_processado.zip https://github.com/cauamendesdev07/pi-vulnerabilidade-energetica/releases/download/dados-2026-11-30/PI6_processado.zip
Expand-Archive data\PI6_processado.zip -DestinationPath data\
```

Fica assim:

```
data/PI6_processado/
├── Energia/ · Clima/ · Infraestrutura-Cidade/ · Reclamacao-Percepcao/   parquets
├── pi6.duckdb                                                           views sobre os parquets
└── _controle/                                                           relatórios, manifesto, indice_distritos.csv
```

Para conferir o download, compare o SHA-256 do zip (`sha256sum` no Linux, `Get-FileHash` no PowerShell) com o da página do Release.

### 3. Python

Linux e macOS:

```bash
python3.12 -m venv .venv
source .venv/bin/activate
pip install -e .
export PI6_PROCESSADO="$PWD/data/PI6_processado"
```

Windows (PowerShell):

```powershell
py -3.12 -m venv .venv
.venv\Scripts\Activate.ps1
pip install -e .
$env:PI6_PROCESSADO = "$PWD\data\PI6_processado"
```

A variável `PI6_PROCESSADO` só vale no terminal aberto. Em um terminal novo, ative o `.venv` e defina a variável de novo. Sem ela, os scripts procuram a pasta do Colab.

### 4. Análises e índice

```bash
python -m pi6.analysis.conferencias_banco
python -m pi6.analysis.analises_distrito
python -m pi6.analysis.sensibilidade_evento
python -m pi6.analysis.indice_vulnerabilidade
```

Cada script mostra o resultado na tela e grava um relatório `.txt` em `data/PI6_processado/_controle/`. O índice também grava `_controle/indice_distritos.csv`: Vila Andrade em 1º, 143 dias na janela de evento.

`conferencias_banco` tem uma conferência que lê os originais. Sem eles, aparece "arquivos originais de interrupções não encontrados" e o script continua.

### 5. Dashboard (Superset)

```bash
cd dashboards
cp .env.example .env
```

No `.env`:

| Variável | Valor |
| --- | --- |
| `PI6_PROCESSADO` | `../data/PI6_processado` (já vem assim; relativo à pasta `dashboards/`) |
| `SUPERSET_SECRET_KEY` | gere com `python -c "import secrets; print(secrets.token_urlsafe(42))"` |
| `SUPERSET_ADMIN_PASSWORD` | uma senha qualquer, para entrar na tela |

Suba e abra <http://localhost:8088/superset/dashboard/pi6/>:

```bash
docker compose up -d --build
```

Na primeira vez, o Docker baixa a imagem do Superset (~800 MB) e o serviço `init` cria o administrador e importa os dashboards. Depois disso, sobe em menos de um minuto. O fundo do mapa vem do OpenStreetMap e precisa de internet.

| Para | Comando (dentro de `dashboards/`) |
| --- | --- |
| Parar | `docker compose down` |
| Ver o que deu errado | `docker compose logs init` ou `docker compose logs superset` |
| Recomeçar do zero (apaga usuário e edições feitas na tela) | `docker compose down -v` |

O que tem em cada aba e como mudar o dashboard: [dashboards/README.md](dashboards/README.md).

### Problemas comuns

| Sintoma | Causa e solução |
| --- | --- |
| `Banco não encontrado: /content/drive/MyDrive/PI6_processado/pi6.duckdb` | `PI6_PROCESSADO` não foi definida neste terminal (passo 3) |
| PowerShell não deixa rodar `Activate.ps1` | `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` e tente de novo |
| `init` para com `pi6.duckdb não encontrado` | `PI6_PROCESSADO` do `dashboards/.env` não aponta para a pasta descompactada |
| Porta 8088 ocupada | mude `SUPERSET_PORTA` no `dashboards/.env` |
| Mapa sem fundo | o fundo vem do OpenStreetMap: precisa de internet |

### Refazer os dados (Google Colab)

Os ETLs leem os originais da pasta `PI6/` do Drive e rodam no Colab.

1. Abra um notebook de `notebooks/` no Colab: **Arquivo → Abrir notebook → GitHub**, cole o endereço deste repositório.
2. Rode a preparação: ela monta o Drive, baixa o código e instala o pacote `pi6`.
3. Rode as etapas na ordem. Cada uma grava o relatório em `PI6_processado/_controle/`.

| Notebook | Quando rodar |
| --- | --- |
| `01_coleta_e_diagnostico` | Só quando chegam arquivos novos (inventário e perfis) |
| `02_etl` | Para refazer os parquets. Ordem: 01, 01b, 02, 03, …, 08 |
| `03_banco_e_analises` | Depois do 02, para montar o `pi6.duckdb` e gerar o índice |

Cada etapa também roda como módulo (`python -m pi6.processing.etl_02_interrupcoes`, `python -m pi6.database.montar_banco`). Os caminhos padrão são os do Colab (`/content/drive/MyDrive/PI6` e `/content/drive/MyDrive/PI6_processado`); para outro lugar, defina `PI6_RAIZ` e `PI6_PROCESSADO` (veja `.env.example`).

## Documentação

- [docs/metodologia.md](docs/metodologia.md): fontes, regras, critério de dia de evento e índice
- [docs/decisoes.md](docs/decisoes.md): registro das decisões 1 a 20
- [docs/resultados.md](docs/resultados.md): resultados da etapa 5
- [data/README.md](data/README.md): onde ficam os dados e o que cada parquet contém

## Fontes

ANEEL (interrupções, ocorrências emergenciais, DEC/FEC, BDGD da Enel SP, Ouvidoria), INMET (estações A701 Mirante de Santana e A771 Interlagos), Prefeitura de São Paulo / GeoSampa (distritos, ocorrências da Defesa Civil, IPVS do Censo 2022, favelas, subprefeituras). Todas são dados abertos públicos.
