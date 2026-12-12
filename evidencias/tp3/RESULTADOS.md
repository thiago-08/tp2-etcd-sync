# TP3 — Resultados dos experimentos (família F2: elemento do Cluster Store)

Gerado por `scripts/tp3_collect.py` a partir de `evidencias/tp3/*/semente*/summary.json` (verificador `scripts/tp3_verify.py`). Carga em todas as execuções: 5 clientes × 10 pedidos, pausa de 1–5 s entre pedidos, 5 nós do Cluster Sync, Store com 3 membros etcd v3.5.17, falha na 12ª escrita em R. Tempos de falha medidos no relógio do observador; latências no relógio de cada processo.

## base — sem falha (referência)

| semente | verificação | concluídos | aplicados 1× | >1× | não aplic. | confirmadas perdidas | reenvios cliente | tentativas extra | desconhecidas | dedup. | eleição (s) | recuperação (s) | sem atender (s) | reintegração (s) | lat. mediana (s) | lat. p95 (s) | réplicas convergem |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | APROVADO | 50 | 50 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | - | - | - | - | 0.02 | 0.07 | sim |
| 2 | APROVADO | 50 | 50 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | - | - | - | - | 0.02 | 0.07 | sim |
| 3 | APROVADO | 50 | 50 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | - | - | - | - | 0.02 | 0.07 | sim |
| **média** | | 50 | 50 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | - | - | - | - | 0.02 | 0.07 | |

## m1-leader — momento 1 — sem operação em andamento, cai o líder

| semente | verificação | concluídos | aplicados 1× | >1× | não aplic. | confirmadas perdidas | reenvios cliente | tentativas extra | desconhecidas | dedup. | eleição (s) | recuperação (s) | sem atender (s) | reintegração (s) | lat. mediana (s) | lat. p95 (s) | réplicas convergem |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | APROVADO | 50 | 50 | 0 | 0 | 0 | 0 | 2 | 0 | 0 | 1.03 | 1.15 | 1.42 | 0.41 | 0.02 | 1.38 | sim |
| 2 | APROVADO | 50 | 50 | 0 | 0 | 0 | 0 | 3 | 0 | 0 | 1.23 | 1.39 | 2.66 | 0.81 | 0.02 | 1.52 | sim |
| 3 | APROVADO | 50 | 50 | 0 | 0 | 0 | 0 | 2 | 0 | 0 | 0.93 | 1.13 | 2.71 | 0.81 | 0.02 | 0.44 | sim |
| **média** | | 50 | 50 | 0 | 0 | 0 | 0 | 2.33 | 0 | 0 | 1.06 | 1.23 | 2.26 | 0.68 | 0.02 | 1.12 | |

Semente 1 — pedido atingido pela falha: **c1-3** → aplicado_uma_vez (seq 12), confirmado = sim, envios do cliente = 1, tentativas no Store = 2 (desconhecidas = 0, deduplicado = não), réplicas contatadas = store1, store2, latência no Store = 1.39 s. Novo líder: store1; reintegração: membro alcançou o líder em 0.41 s.

## m1-follower — momento 1 — sem operação em andamento, cai um seguidor

| semente | verificação | concluídos | aplicados 1× | >1× | não aplic. | confirmadas perdidas | reenvios cliente | tentativas extra | desconhecidas | dedup. | eleição (s) | recuperação (s) | sem atender (s) | reintegração (s) | lat. mediana (s) | lat. p95 (s) | réplicas convergem |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | APROVADO | 50 | 50 | 0 | 0 | 0 | 0 | 2 | 0 | 0 | - | 0.41 | 0.72 | 0.81 | 0.02 | 0.45 | sim |
| 2 | APROVADO | 50 | 50 | 0 | 0 | 0 | 0 | 2 | 0 | 0 | - | 0.01 | 1.33 | 1.02 | 0.02 | 0.26 | sim |
| 3 | APROVADO | 50 | 50 | 0 | 0 | 0 | 0 | 2 | 0 | 0 | - | 0.41 | 1.90 | 0.61 | 0.02 | 0.24 | sim |
| **média** | | 50 | 50 | 0 | 0 | 0 | 0 | 2 | 0 | 0 | - | 0.28 | 1.32 | 0.81 | 0.02 | 0.32 | |

Semente 1 — pedido atingido pela falha: **c5-3** → aplicado_uma_vez (seq 12), confirmado = sim, envios do cliente = 1, tentativas no Store = 2 (desconhecidas = 0, deduplicado = não), réplicas contatadas = store2, store3, latência no Store = 0.66 s. Novo líder: mantido; reintegração: membro alcançou o líder em 0.81 s.

## m2-leader — momento 2 — pedido recebido por um seguidor e encaminhado; líder isolado e depois cai

| semente | verificação | concluídos | aplicados 1× | >1× | não aplic. | confirmadas perdidas | reenvios cliente | tentativas extra | desconhecidas | dedup. | eleição (s) | recuperação (s) | sem atender (s) | reintegração (s) | lat. mediana (s) | lat. p95 (s) | réplicas convergem |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | APROVADO | 50 | 50 | 0 | 0 | 0 | 0 | 2 | 1 | 0 | 1.86 | 3.21 | 3.35 | 0.61 | 0.02 | 3.28 | sim |
| 2 | APROVADO | 50 | 50 | 0 | 0 | 0 | 0 | 3 | 1 | 0 | 1.45 | 3.62 | 4.84 | 0.21 | 0.02 | 3.73 | sim |
| 3 | APROVADO | 50 | 50 | 0 | 0 | 0 | 0 | 2 | 1 | 0 | 0.93 | 3.21 | 4.52 | 0.41 | 0.02 | 1.40 | sim |
| **média** | | 50 | 50 | 0 | 0 | 0 | 0 | 2.33 | 1 | 0 | 1.41 | 3.35 | 4.24 | 0.41 | 0.02 | 2.80 | |

Semente 1 — pedido atingido pela falha: **c1-3** → aplicado_uma_vez (seq 12), confirmado = sim, envios do cliente = 1, tentativas no Store = 2 (desconhecidas = 1, deduplicado = não), réplicas contatadas = store1, store2, latência no Store = 3.31 s. Novo líder: store2; reintegração: membro alcançou o líder em 0.61 s.

## m2-follower — momento 2 — pedido recebido por um seguidor isolado dos pares; o seguidor cai

| semente | verificação | concluídos | aplicados 1× | >1× | não aplic. | confirmadas perdidas | reenvios cliente | tentativas extra | desconhecidas | dedup. | eleição (s) | recuperação (s) | sem atender (s) | reintegração (s) | lat. mediana (s) | lat. p95 (s) | réplicas convergem |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | APROVADO | 50 | 50 | 0 | 0 | 0 | 0 | 2 | 1 | 0 | - | 1.73 | 1.94 | 0.41 | 0.02 | 1.69 | sim |
| 2 | APROVADO | 50 | 50 | 0 | 0 | 0 | 0 | 2 | 1 | 0 | - | 1.74 | 2.94 | 0.41 | 0.02 | 1.71 | sim |
| 3 | APROVADO | 50 | 50 | 0 | 0 | 0 | 0 | 2 | 1 | 0 | - | 1.75 | 3.06 | 0.21 | 0.02 | 0.45 | sim |
| **média** | | 50 | 50 | 0 | 0 | 0 | 0 | 2 | 1 | 0 | - | 1.74 | 2.65 | 0.34 | 0.02 | 1.28 | |

Semente 1 — pedido atingido pela falha: **c1-3** → aplicado_uma_vez (seq 12), confirmado = sim, envios do cliente = 1, tentativas no Store = 2 (desconhecidas = 1, deduplicado = não), réplicas contatadas = store1, store2, latência no Store = 1.84 s. Novo líder: mantido; reintegração: membro alcançou o líder em 0.41 s.

## m3-leader — momento 3 — líder grava no próprio log, propagação interrompida; líder cai

| semente | verificação | concluídos | aplicados 1× | >1× | não aplic. | confirmadas perdidas | reenvios cliente | tentativas extra | desconhecidas | dedup. | eleição (s) | recuperação (s) | sem atender (s) | reintegração (s) | lat. mediana (s) | lat. p95 (s) | réplicas convergem |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | APROVADO | 50 | 50 | 0 | 0 | 0 | 0 | 2 | 1 | 0 | 1.24 | 1.74 | 1.85 | 0.21 | 0.02 | 1.77 | sim |
| 2 | APROVADO | 50 | 50 | 0 | 0 | 0 | 0 | 2 | 1 | 0 | 0.93 | 1.75 | 2.92 | 0.41 | 0.02 | 1.86 | sim |
| 3 | APROVADO | 50 | 50 | 0 | 0 | 0 | 0 | 2 | 1 | 0 | 0.94 | 1.75 | 3.02 | 0.41 | 0.02 | 0.42 | sim |
| **média** | | 50 | 50 | 0 | 0 | 0 | 0 | 2 | 1 | 0 | 1.04 | 1.74 | 2.60 | 0.34 | 0.02 | 1.35 | |

Semente 1 — pedido atingido pela falha: **c5-3** → aplicado_uma_vez (seq 12), confirmado = sim, envios do cliente = 1, tentativas no Store = 2 (desconhecidas = 1, deduplicado = não), réplicas contatadas = store1, store3, latência no Store = 1.82 s. Novo líder: store2; reintegração: membro alcançou o líder em 0.21 s.

## m3-follower — momento 3 — um seguidor isolado durante a propagação; líder confirma com 2 de 3

| semente | verificação | concluídos | aplicados 1× | >1× | não aplic. | confirmadas perdidas | reenvios cliente | tentativas extra | desconhecidas | dedup. | eleição (s) | recuperação (s) | sem atender (s) | reintegração (s) | lat. mediana (s) | lat. p95 (s) | réplicas convergem |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | APROVADO | 50 | 50 | 0 | 0 | 0 | 0 | 1 | 0 | 0 | - | 0.01 | 0.13 | 0.41 | 0.02 | 0.11 | sim |
| 2 | APROVADO | 50 | 50 | 0 | 0 | 0 | 0 | 1 | 0 | 0 | - | 0.01 | 1.23 | 0.21 | 0.02 | 0.14 | sim |
| 3 | APROVADO | 50 | 50 | 0 | 0 | 0 | 0 | 1 | 0 | 0 | - | 0.01 | 1.33 | 0.06 | 0.02 | 0.12 | sim |
| **média** | | 50 | 50 | 0 | 0 | 0 | 0 | 1 | 0 | 0 | - | 0.01 | 0.90 | 0.23 | 0.02 | 0.12 | |

Semente 1 — pedido atingido pela falha: **c1-3** → aplicado_uma_vez (seq 12), confirmado = sim, envios do cliente = 1, tentativas no Store = 1 (desconhecidas = 0, deduplicado = não), réplicas contatadas = store3, latência no Store = 0.10 s. Novo líder: mantido; reintegração: membro alcançou o líder em 0.41 s.

## m3-ack-lost — momento 3 — confirmada pela maioria, líder cai antes de a resposta chegar (resposta perdida)

| semente | verificação | concluídos | aplicados 1× | >1× | não aplic. | confirmadas perdidas | reenvios cliente | tentativas extra | desconhecidas | dedup. | eleição (s) | recuperação (s) | sem atender (s) | reintegração (s) | lat. mediana (s) | lat. p95 (s) | réplicas convergem |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | APROVADO | 50 | 50 | 0 | 0 | 0 | 0 | 3 | 1 | 1 | 0.82 | 0.98 | 1.29 | 0.81 | 0.02 | 1.29 | sim |
| 2 | APROVADO | 50 | 50 | 0 | 0 | 0 | 0 | 3 | 1 | 1 | 0.93 | 1.07 | 2.53 | 0.61 | 0.02 | 1.23 | sim |
| 3 | APROVADO | 50 | 50 | 0 | 0 | 0 | 0 | 4 | 1 | 1 | 0.82 | 0.98 | 2.47 | 0.41 | 0.02 | 0.42 | sim |
| **média** | | 50 | 50 | 0 | 0 | 0 | 0 | 3.33 | 1 | 1 | 0.86 | 1.01 | 2.10 | 0.61 | 0.02 | 0.98 | |

Semente 1 — pedido atingido pela falha: **c2-3** → aplicado_uma_vez (seq 12), confirmado = sim, envios do cliente = 1, tentativas no Store = 3 (desconhecidas = 1, deduplicado = sim), réplicas contatadas = store1, store2, store3, latência no Store = 1.25 s. Novo líder: store2; reintegração: membro alcançou o líder em 0.81 s.

## quorum-loss — extensão — caem 2 membros (líder + seguidor): sem quórum

| semente | verificação | concluídos | aplicados 1× | >1× | não aplic. | confirmadas perdidas | reenvios cliente | tentativas extra | desconhecidas | dedup. | eleição (s) | recuperação (s) | sem atender (s) | reintegração (s) | lat. mediana (s) | lat. p95 (s) | réplicas convergem |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | APROVADO | 50 | 50 | 0 | 0 | 0 | 1 | 15 | 0 | 0 | - | 25.70 | 26.28 | 0.41 | 0.02 | 25.86 | sim |
| 2 | APROVADO | 50 | 50 | 0 | 0 | 0 | 1 | 16 | 0 | 0 | - | 26.18 | 27.72 | 1.01 | 0.02 | 26.59 | sim |
| 3 | APROVADO | 50 | 50 | 0 | 0 | 0 | 1 | 16 | 0 | 0 | - | 25.51 | 27.13 | 0.81 | 0.02 | 23.97 | sim |
| **média** | | 50 | 50 | 0 | 0 | 0 | 1 | 15.67 | 0 | 0 | - | 25.80 | 27.04 | 0.75 | 0.02 | 25.48 | |

Semente 1 — pedido atingido pela falha: **c1-3** → aplicado_uma_vez (seq 16), confirmado = sim, envios do cliente = 2, tentativas no Store = 13 (desconhecidas = 0, deduplicado = não), réplicas contatadas = store1, store2, store3, latência no Store = 21.17 s. Novo líder: -; reintegração: membro alcançou o líder em 0.41 s.
Sondagem sem quórum em store2: leitura serializável = {"ok": true, "counter": 11, "revision": 12}; linearizável = {"ok": false, "error": "Deadline Exceeded"}.
