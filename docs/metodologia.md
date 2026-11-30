# Metodologia

**Pergunta:** quais regiões de São Paulo apresentam maior vulnerabilidade a interrupções de energia durante eventos climáticos extremos?

Recorte: cidade de São Paulo (IBGE 3550308), concessionária Enel SP, período 2018–2025, unidade espacial distrito (96). Os resultados descrevem **associações**, não causa: o projeto não afirma que a chuva "causou" uma interrupção.

## Fluxo dos dados

```
Fontes públicas ─(download manual)─▶ Drive PI6/ (RAW, nunca alterado)
   ─▶ Colab: ETLs 01–08 (Polars, PyArrow, GeoPandas) ─▶ Drive PI6_processado/ (parquets)
   ─▶ montar_banco: pi6.duckdb (só views, caminho relativo) ─▶ análises e índice
   ─▶ cópia da pasta na máquina ─▶ Superset (Docker)
```

| Etapa | Script | O que faz |
| --- | --- | --- |
| ETL 01 | `pi6.processing.etl_01_base_espacial` | Distritos (GeoSampa), conjuntos da Enel SP (BDGD 2019 e 2021) e ponte conjunto × distrito por área |
| ETL 01b | `pi6.processing.etl_01b_rede` | Ponte alimentador × distrito pelos consumidores BT e indicadores de rede (km aéreo, % aérea) |
| ETL 02 | `pi6.processing.etl_02_interrupcoes` | Interrupções da Enel SP na capital, com causa em 4 partes e marcação da regra do DEC |
| ETL 03 | `pi6.processing.etl_03_base_social` | População, IPVS (Censo 2022), favelas e subprefeituras por distrito |
| ETL 04 | `pi6.processing.etl_04_inmet` | Chuva e rajada das estações A701 e A771, em hora local; linha "CIDADE" = maior valor das duas |
| ETL 05 | `pi6.processing.etl_05_defesa_civil` | Ocorrências da Defesa Civil (quedas de árvore etc.) localizadas no distrito |
| ETL 06 | `pi6.processing.etl_06_ouvidoria` | Reclamações da Ouvidoria ANEEL da capital, por dia |
| ETL 07 | `pi6.processing.etl_07_ocorrencias` | Ocorrências emergenciais (tempos de preparo, deslocamento e execução) |
| ETL 08 | `pi6.processing.etl_08_dec_fec` | DEC/FEC oficiais 2018–2019 e conferência do cálculo |
| Banco | `pi6.database.montar_banco` | Views base sobre os parquets + `sql/01` a `sql/05` |

## Regras principais

**Enel SP nos dados.** Nas interrupções e na Ouvidoria aparece como `ELETROPAULO` (com espaços à direita nas interrupções; o filtro remove os espaços). Nas ocorrências emergenciais, filtra-se `NomAgente` contendo `ELETROPAULO`.

**Versão da BDGD.** Os conjuntos foram revisados entre 2019 e 2020. Interrupções de 2018–2019 usam a BDGD 2019; de 2020 em diante, a BDGD 2021 (`pi6.config.VIGENCIA`). Ocorrências com conjunto ausente da ponte do ano usam a ponte da outra versão (decisão 17).

**Localização das interrupções** (`sql/02_rateio.sql`). Cada interrupção é repartida entre distritos pela ponte do alimentador (peso = consumidores BT); sem alimentador, pela ponte do conjunto (peso = área). A parte fora da capital fica de fora.

**Regra do DEC.** O DEC oficial é reproduzido só com interrupções de `IdeMotivoInterrupcao = 0` e duração ≥ 3 min (Spearman 1,00 com o oficial em 2018–2019). Motivo diferente de 0 é expurgado do DEC. O índice usa o **CHI total**, porque o expurgado inclui justamente as emergências (66–69% do CHI em 2023–2025).

**Horas por consumidor.** CHI do distrito ÷ consumidores BT do distrito, média anual de 2018–2025.

## Dia de evento — critério D (`sql/03_dia.sql`, decisão 18)

Um dia é de evento se, na cidade:

- a rajada máxima ≥ p99 dos dias do período, **ou**
- a chuva total ≥ p99, **ou**
- as quedas de árvore da Defesa Civil ≥ p99.

A janela de evento é o dia de evento mais o dia seguinte (restabelecimentos que passam da meia-noite). As quedas entram como segundo gatilho porque as 2 estações do INMET não captam bem tempestades locais (03/11/2023). O critério foi escolhido num teste com 6 alternativas (`pi6.analysis.sensibilidade_evento`).

## Índice de vulnerabilidade (`sql/05_indice.sql`, decisões 19 e 20)

Quatro componentes, cada um convertido em **posição percentil** entre os 96 distritos (0 = menos vulnerável, 1 = mais):

| Componente | Variável | Fonte |
| --- | --- | --- |
| Impacto | horas sem energia por consumidor em dias da janela de evento, média anual | ETL 02 + critério D |
| Resposta | tempo médio de preparo das ocorrências em dias de evento (min) | ETL 07 |
| Exposição | quedas de árvore por 100 km de rede aérea × parte aérea da rede; **0 quando não há rede aérea** | ETL 05 + ETL 01b |
| Social | média das posições de % da população em IPVS alto e % de domicílios em favela | ETL 03 |

- **Índice principal** (`indice`, `posicao`, `classe`): média simples, 25% cada.
- **Teste de robustez** (`indice_40`): 40% impacto, 20% para cada um dos outros.
- **Classe:** quintis (`ntile(5)`), 5 = mais vulnerável.
- Componente sem valor recebe 0,5 (posição neutra).
- Os valores são arredondados a 6 casas antes do cálculo da posição, para que empates não dependam da ordem das somas em ponto flutuante.

A posição percentil evita que um distrito extremo (Marsilac, rural e com poucos consumidores) achate a escala dos demais.

## Limitações

- A BDGD é uma fotografia anual; 2020–2025 usam a rede de 2021.
- A Defesa Civil depende de chamado e não tem hora: o cruzamento é diário e áreas que chamam menos podem parecer menos afetadas.
- Só 2 estações do INMET na capital.
- A Ouvidoria só tem município: entra como série da cidade, não por distrito.
- Impacto e resposta se sobrepõem (restauração lenta já aumenta as horas). Sem o componente de resposta, o ranking tem Spearman 0,960 com o principal.
- 2026 está fora do MVP (ano parcial e com esquema novo da ANEEL).
