# Resultados

Fonte: relatórios da etapa 5 (29/11/2026), gerados no Colab com os dados reais: `_controle/indice_relatorio.txt`, `sensibilidade_relatorio.txt` e `indice_distritos.csv` em `PI6_processado/`. Período 2018–2025. Resultados são associações, não causa.

## Resposta à pergunta

**Os distritos mais vulneráveis estão no sul e no oeste da cidade.** A classe 5 (19 distritos) tem 11 distritos do Sul, 7 do Oeste e 1 do Norte (São Domingos). Nenhum distrito do Leste ou do Centro está nela.

**Mais vulneráveis** (índice principal, 25% cada componente): Vila Andrade, Vila Sônia, Campo Limpo, Capão Redondo, Morumbi, Jardim São Luís, Rio Pequeno, Butantã, Campo Belo, Cidade Ademar, Pedreira, Raposo Tavares, Campo Grande, Jaguaré, Cursino, Jardim Ângela, São Domingos e Jabaquara (empatados), Vila Leopoldina, Santo Amaro.

**Menos vulneráveis:** Bela Vista, República, Sé, Ponte Rasa, São Miguel.

Há dois perfis de vulnerabilidade no sul e oeste:

- áreas arborizadas de renda mais alta (Morumbi, Butantã, Campo Belo, Santo Amaro): exposição alta, componente social baixo;
- periferias (Jardim Ângela, Capão Redondo, Jardim São Luís): componente social alto, exposição menor.

Vila Andrade reúne os dois perfis e é a 1ª colocada.

A tabela completa, com os 4 componentes por distrito, está em `PI6_processado/_controle/indice_distritos.csv` e na view `v_indice`.

## Dias de evento (critério D)

- 83 dias de evento; 143 dias na janela (evento + dia seguinte), 4,9% dos dias do período.
- Esses dias concentram **41,2% do CHI** de 2018–2025.
- O critério pega 14 dos 15 piores dias de CHI.

| Critério | Dias na janela | % dos dias | Parte do CHI | Top 15 de CHI pegos |
|---|---|---|---|---|
| A: rajada ou chuva p99 | 110 | 3,8% | 28% | 10 |
| B: rajada ou chuva p98 | 209 | 7,2% | 43% | 13 |
| C: rajada ou chuva p97 | 309 | 10,6% | 48% | 13 |
| **D: A ou quedas p99 (decidido)** | **143** | **4,9%** | **41%** | **14** |
| E: B ou quedas p98 | 258 | 8,8% | 48% | 15 |
| F: só quedas p99 | 49 | 1,7% | 26% | 11 |

## Robustez do índice

- Pesos 25% cada × 40/20/20/20: Spearman 0,989; nenhum distrito muda mais de uma classe.
- Sem o componente de resposta: Spearman 0,960; 14 dos 15 primeiros em comum.
- Ranking por distrito estável entre os critérios de evento B–E (Spearman 0,91–0,93 com o A).

## Validação

- O cálculo do DEC a partir das interrupções reproduz o DEC oficial de 2018–2019 (Spearman 1,00) com a regra motivo 0 e duração ≥ 3 min.
