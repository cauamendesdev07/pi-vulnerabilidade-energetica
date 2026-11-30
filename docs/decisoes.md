# Registro de decisões

Cópia em markdown do documento "Escopo do projeto e registro de decisões" (29/11/2026). Uma decisão só é reaberta com motivo técnico concreto.

| # | Data | Ideia anterior | O que mudou | Por quê |
| --- | --- | --- | --- | --- |
| 1 | 27/11/2026 | Estrutura do R2 sem SampaNews | SampaNews entrou como provedor próprio em Infraestrutura-Cidade | A equipe já tinha baixado a série de precipitação |
| 2 | 27/11/2026 | Subir todos os originais para `raw/` no R2 | Subir só os originais do escopo | O total baixado (~8 GB) ficava perto do limite gratuito do R2 |
| 3 | 27/11/2026 | Upload seletivo de originais (~4,9 GB) | Abandonado antes de qualquer envio | Com as fontes nacionais grandes, estouraria o limite |
| 4 | 27/11/2026 | R2 como camada RAW | **Drive = RAW**; R2 = só dados usados, processados em Parquet | Só usamos uma fração pequena das fontes nacionais, e o Drive tem ~400 GB livres |
| 5 | 27/11/2026 | Período do MVP 2019–2025 (sugestão) | Período em aberto; processamento de 2018–2025 | Janela final definida depois, por filtro no DuckDB |
| 6 | 28/11/2026 | Unidade espacial em aberto | **Distrito é viável** via BDGD | Os códigos da camada CONJ batem com 100% das interrupções de cada ano |
| 7 | 28/11/2026 | SP156 descartado por ir só até jul/2023 | SP156 voltou como candidato | Os arquivos cobrem 2012–2026 |
| 8 | 28/11/2026 | SP156 como fonte de árvores | **GeoSampa (Defesa Civil)** como fonte de quedas de árvore; SP156 na fase 2 | Registra quedas reais, com ponto e data limpos |
| 9 | 28/11/2026 | Nada vai para o R2 por enquanto | Processados ficam em `PI6_processado/` no Drive | Decisão da equipe |
| 10 | 28/11/2026 | Camadas de rede da BDGD fora do MVP | **Rede entra no MVP:** ponte alimentador × distrito ponderada por consumidores e indicadores de rede por distrito | Alimentadores das interrupções batem 98–100% com a BDGD |
| 11 | 28/11/2026 | % de rede aérea das duas BDGDs | Só a BDGD 2021 (TIP_INST) é válida; 2019 usa o valor da 2021 | ODI_FAS da BDGD 2019 mostrava o centro como aéreo, o que não é real |
| 12 | 28/11/2026 | Acrescentar só o que chega | **Arquivos novos:** roda-se o inventário e refazem-se por inteiro só os ETLs afetados | Evita duplicatas e versões misturadas |
| 13 | 28/11/2026 | Reclamações e base social na fase 2 | **Ouvidoria ANEEL, IPVS (Censo 2022), favelas e subprefeituras entram no MVP** | Enel SP identificável na Ouvidoria; IPVS traz a população real e domicílios por setor |
| 14 | 28/11/2026 | Causa por palavras-chave | Causa separada em origem / tipo / grupo / detalhe | As causas seguem a taxonomia da ANEEL em dois formatos |
| 15 | 29/11/2026 | `pi6.duckdb` com tabelas copiadas (sugestão) | DuckDB leria do R2 | **Substituída pela 16 no mesmo dia, antes de qualquer envio** |
| 16 | 29/11/2026 | DuckDB lendo do R2 | **Arquivos locais na máquina; o DuckDB lê os parquets locais. R2 fora do fluxo.** `pi6.duckdb` só com views de caminho relativo | Mais simples, sem credenciais nem internet no dashboard |
| 17 | 29/11/2026 | Duplicatas e conjuntos fora da ponte a conferir | Ocorrências com conjunto ausente da ponte do ano usam a ponte da outra versão; Defesa Civil sem as 5 cópias idênticas; demais repetições mantidas | São eventos diferentes; ocorrências de 2018 já usam códigos novos de conjunto |
| 18 | 29/11/2026 | Dia de evento = rajada ou chuva no p99 (sugestão) | **Critério D: rajada ou chuva da cidade ≥ p99, ou quedas de árvore ≥ p99; janela = dia + dia seguinte** | Pega 14 dos 15 piores dias de CHI marcando 4,9% dos dias; o critério só de clima perdia 03/11/2023 |
| 19 | 29/11/2026 | Índice em aberto | **4 componentes em posição percentil:** impacto, resposta, exposição, social | A posição percentil evita a distorção por Marsilac |
| 20 | 29/11/2026 | Período em aberto; duas opções de peso | **Período 2018–2025. Índice principal = 25% cada; 40/20/20/20 como teste de robustez. Distrito sem rede aérea tem exposição 0. 2026 fora do MVP** | As duas opções dão Spearman 0,989; 2026 é ano parcial e com esquema novo |

## Escopo decidido

- Recorte: cidade de São Paulo (IBGE 3550308), Enel SP (nos dados da ANEEL, `ELETROPAULO`).
- Período: 2018–2025.
- Arquitetura: Drive (RAW) → Colab → `PI6_processado/` → cópia na máquina → DuckDB (views sobre os parquets) → Superset.
- Originais nunca são alterados.
- Localização das interrupções: alimentador → ponte por consumidores (principal); conjunto → ponte por área (plano B); versão da BDGD pelo ano.
- Unidade espacial: distrito, com agregação por subprefeitura e região no dashboard.

## Em aberto

- Como a pasta `PI6_processado/` chega à máquina (download do Drive ou Google Drive para computador).
- Se alagamento, inundação e deslizamento entram no índice (hoje ficam como contexto).
- Significado de cada código de `IdeMotivoInterrupcao` diferente de 0.
- Se o salto do CHI por vento (12–15% → 44–51% a partir de 2022) é efeito dos eventos ou mudança de classificação.
