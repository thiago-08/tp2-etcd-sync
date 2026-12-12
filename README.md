# TP3 — Replicação e tolerância a falhas (BCC362)

Trilha **B4 — etcd como Store didático**. O recurso `R` do TP2 deixa de ser um `sleep`: cada acesso autorizado pelo
Cluster Sync altera um dado replicado num **cluster etcd de 3 membros (Raft)**, com **deduplicação por `request_id`** na
própria transação de atualização. A família de falhas escolhida é a **F2 (elemento do Cluster Store)**, executada nos 3
momentos, com queda do **líder** e de um **seguidor**.

Resultados: [`evidencias/tp3/RESULTADOS.md`](evidencias/tp3/RESULTADOS.md) e
[`evidencias/tp3/ANALISE.md`](evidencias/tp3/ANALISE.md). Foram **27/27 execuções aprovadas** (9 cenários × 3
repetições, 1350 pedidos): todos aplicados uma vez, sem efeitos repetidos, sem confirmadas perdidas, e as réplicas
convergiram em todas.

O Cluster Sync (mutex no etcd, semáforo e scripts do TP2) é reaproveitado sem mudanças. A documentação dele está na
branch `feature/semaforo-evidencias`.

## 1. Arquitetura

```
 c1..c5 ─► node1..node5 ──acquire/release──► etcd-sync (1 membro)      /clustersync/...  → QUEM pode escrever
            (Cluster Sync)  ──Txn / leitura──► store1, store2, store3   /store/R/...      → O QUE R vale
                 │                               └─ Raft entre si (rede peernet)
                 └─ BEGIN/END ─► observer ◄─ eventos ─ controlador de falhas (scripts/tp3_run.py)
```

| Papel | Implantação | Namespace | Responsabilidade |
|---|---|---|---|
| Cluster Sync | `node1..node5` + `etcd-sync` (mutex do TP2: lease, fila por `create_revision`, watch) | `/clustersync/locks/R/` | sincronização: um único escritor de R por vez |
| Cluster Store | `store1..store3` (etcd, Raft) | `/store/R/` | armazenamento replicado de R, histórico e deduplicação |
| Observador | `observer` | — | registra BEGIN/END (exclusão mútua) e a linha do tempo das falhas |

Sync e Store usam a mesma tecnologia, mas em **clusters etcd separados**: uma falha no Store não afeta o mutex. Cada
processo roda num contêiner Docker, e eles se comunicam pela rede: `appnet` para o tráfego de cliente e `peernet` só
para o Raft entre os membros do Store. O cliente `ci` conhece apenas o nó `nodei`.

Fluxo de um pedido: `REQUEST → acquire(R) → leitura linearizável + Txn no Store → release(R) → COMMITTED | UNKNOWN`.

## 2. Recurso R e atualização com deduplicação

| Chave | Conteúdo |
|---|---|
| `/store/R/counter` | contador |
| `/store/R/log/<seq>` | histórico: a operação `seq` foi o pedido `<request_id>` |
| `/store/R/applied/<request_id>` | registro de deduplicação (com o `seq` recebido) |

Cada atualização é **uma transação condicional** (`clustersync/store.py`), que entra no log Raft como uma única entrada:

```
lê counter (linearizável) -> valor n, mod_revision m
Txn  If   version(applied/<rid>) == 0  AND  mod_revision(counter) == m
     Then counter = n+1 ; applied/<rid> ; log/<n+1>          -> APPLIED
     Else lê applied/<rid>  -> se existe: DUPLICATE (mesmo seq); senão: R mudou, relê e tenta de novo
```

Um reenvio do mesmo `request_id`, por qualquer nó e para qualquer membro, nunca gera um segundo incremento.

**Revisão × commit × leitura**

* **Revisão** (`header.revision`): contador MVCC do etcd. Cada Txn aplicada cria uma revisão nova.
* **Commit**: a entrada está no WAL da maioria e não pode mais ser perdida. O `raft_term` identifica o mandato do
  líder que confirmou.
* **Leitura linearizável**: confirma com o líder, e por isso exige quórum.
* **Leitura serializável**: responde com a cópia local do membro, que pode estar atrasada.

## 3. Contrato de `COMMITTED`

* O nó responde `COMMITTED` **somente depois que a Txn retornou** com `APPLIED`, ou com `DUPLICATE` (prova de que
  uma tentativa anterior foi aplicada).
* No etcd, a Txn retorna depois que a entrada foi **gravada com fsync no WAL de 2 dos 3 membros**, confirmada pelo
  líder e aplicada no membro que respondeu.
* **Garantia:** uma operação confirmada sobrevive à queda de qualquer membro, inclusive do líder, porque o Raft só elege
  quem tem todas as entradas confirmadas.
* **Sem maioria:** nenhuma escrita é confirmada.
* **Timeout = resultado desconhecido.** Quando a resposta não chega, o nó troca de membro e reenvia a mesma operação.
  Depois de 20 s sem confirmação, responde `UNKNOWN`, e o cliente reenvia o mesmo `request_id`. A deduplicação
  resolve o caso: o reenvio recebe `DUPLICATE` se a tentativa anterior foi aplicada, ou aplica uma única vez se não foi.

## 4. Como o nó localiza quem pode escrever

Não precisa localizar. Qualquer membro aceita a Txn: o **seguidor encaminha a proposta ao líder** e só responde depois
do commit. Cada nó começa por um membro preferido e, em qualquer erro, passa para o próximo. Um membro sem líder (isolado
ou na minoria) não responde dentro do timeout.

## 5. Configuração das réplicas e versões

| Parâmetro | Valor |
|---|---|
| Membros do Store / quórum | 3 / 2 (`scripts/tp3_compose.py`, `docker-compose.tp3.yml`) |
| Heartbeat / *election timeout* | 100 ms / 1000 ms |
| Durabilidade | fsync do WAL a cada commit (padrão); um volume de disco por membro |
| Pre-vote / CheckQuorum | ligados (padrão v3.5) |
| Timeout por tentativa / prazo por pedido no nó | 3 s / 20 s |
| Reenvio do cliente | até 20 vezes, 1 s entre elas, mesmo `request_id` |
| Carga | 5 clientes × 10 pedidos (pausa de 1–5 s), 5 nós no Sync |

| Componente | Versão |
|---|---|
| etcd (`quay.io/coreos/etcd`) | v3.5.17 |
| Python (imagem `python:3.12-slim`) | 3.12 |
| etcd3 / grpcio / protobuf | 0.12.0 / 1.85.1 / 3.20.3 |
| Docker + Compose v2 | Docker Desktop (WSL2) ou Docker Engine (Linux) |

O etcd roda sem autenticação nem TLS, numa rede Docker privada. **Não há credenciais no repositório.**

## 6. Falhas: família F2 (elemento do Cluster Store)

* **Queda:** `docker kill tp3-storeX`.
* **Omissão:** `docker network disconnect tp3_peernet tp3-storeX`. O membro fica sem Raft, mas ainda recebe pedidos.
  Ele é derrubado 1,5 s depois.
* **Reintegração**, 8 s depois da queda: `docker network connect` + `docker start`. O membro volta com o seu WAL e é
  alcançado pelo líder.

**Hooks.** Para observar momentos curtos, cada nó chama o controlador (`POST /hook`, variável `FAULT_HOOK_URL`) em
`before_op`, `before_txn` e `after_txn`. O controlador dispara a falha na 12ª escrita em R e pode responder:

* `use_endpoint`: direciona a tentativa a um membro;
* `drop_response`: descarta a resposta já recebida, simulando a perda da resposta depois do commit.

Sem `FAULT_HOOK_URL`, os hooks não fazem nada.

| Cenário | Momento F2 | O que acontece |
|---|---|---|
| `base` | — | sem falha (referência) |
| `m1-leader` / `m1-follower` | 1. sem operação em andamento | cai o líder / um seguidor |
| `m2-leader` | 2. pedido recebido, antes da confirmação | seguidor recebe e encaminha; o líder é isolado e cai |
| `m2-follower` | 2 | seguidor isolado recebe o pedido e cai |
| `m3-leader` | 3. durante a escrita/propagação | líder grava no próprio log, a propagação é cortada, o líder cai |
| `m3-follower` | 3 | um seguidor é isolado durante a propagação; o líder confirma com 2 de 3 |
| `m3-ack-lost` | 3 (resposta perdida) | commit na maioria, o líder cai e a resposta é perdida → o reenvio recebe `DUPLICATE` |
| `quorum-loss` | extensão: perda de 2 membros | sem quórum, escritas bloqueiam até a reintegração (25 s) |

## 7. Verificador (`scripts/tp3_verify.py`)

Classifica cada pedido pelo histórico reconstruído de R: **aplicado uma vez, aplicado mais de uma vez, não aplicado ou
desconhecido**. Compara os pedidos confirmados com esse histórico. Para aprovar, todas estas verificações precisam passar:

* sem efeitos repetidos;
* sem confirmadas ausentes;
* todos os pedidos confirmados;
* contador = histórico = registros de deduplicação;
* `seq` do `COMMITTED` coerente com R;
* **réplicas convergentes** (conteúdo, revisão e `HashKV` iguais nos 3 membros);
* exclusão mútua no observador.

Métricas registradas:

* tempo sem atender, recuperação, eleição e reintegração;
* latência mediana e p95;
* pedidos concluídos, reenvios, tentativas desconhecidas e deduplicações;
* efeitos repetidos e confirmadas perdidas.

Os logs registram, por tentativa: `request_id`, membro contatado, revisão, `raft_term`, resultado e latência.

## 8. Execução

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python scripts/tp3_run.py --scenario base            # sobe tudo, roda a carga, injeta a falha, verifica e derruba
python scripts/tp3_run.py --scenario m3-ack-lost --seed 2
bash scripts/tp3_series.sh all                       # 9 cenários × sementes 1, 2, 3 (≈ 25 min)
python scripts/tp3_collect.py                        # gera evidencias/tp3/ (logs selecionados + RESULTADOS.md)
python scripts/show_store.py --watch                 # demonstração: papel, term, revisão e contador de cada réplica
```

* Cada execução grava `logs/tp3-<data>-<cenário>-s<semente>/` com os logs, `store_final.json` e `summary.json`.
* O controlador escuta a porta 17000 do host, e os contêineres o alcançam por `host.docker.internal`.
* `docker` precisa funcionar sem `sudo`.

## 9. Resultados (médias de 3 repetições)

| Cenário | Recuperação (s) | Eleição (s) | Pedido atingido |
|---|---|---|---|
| queda de seguidor (`m1/m2/m3-follower`) | 0,01–1,74 | não há | aplicado no mesmo mandato (no `m2`, depois de um `unknown`) |
| queda do líder (`m1/m2/m3-leader`) | 1,23–3,35 | 1,04–1,41 | aplicado no novo mandato (no `m2`/`m3`, depois de um `unknown`) |
| `m3-ack-lost` | 1,01 | 0,86 | `unknown` → reenvio **DUPLICATE** (mesmo `seq`) |
| `quorum-loss` | 25,80 | sem quórum | `UNKNOWN` ao cliente → reenvio aplicado após a reintegração |

A interpretação e as respostas às questões do seminário estão em `evidencias/tp3/ANALISE.md`.

## 10. Família não escolhida (F1): limitações

* **Expiração da sessão.** Se o nó dono do mutex parar por mais que o TTL do lease (10 s), outro nó entra. O antigo não
  sabe disso até consultar o etcd, e a exclusão mútua seria violada.
* **O dado continua protegido.** O CAS em `mod_revision` impede que uma escrita atrasada, calculada sobre uma leitura
  velha, sobrescreva R, e a deduplicação impede efeito duplo.
* **Fencing completo (não implementado).** Gravar em `/store/R/epoch` o `create_revision` da chave do lock e exigir na
  Txn `epoch ≤ minha_época`.
* **`etcd-sync` com 1 membro** é ponto único de falha do Sync.

## 11. Hipóteses e limites

* Falhas por queda e omissão, sem falhas bizantinas.
* Os contêineres rodam no **mesmo host**: os experimentos não demonstram tolerância à perda do host.
* **Temporizadores.** O *election timeout* de 1 s atrasa a detecção da queda do líder. O timeout de 3 s não distingue
  membro lento de morto, nem pedido perdido de resposta perdida, e por isso o resultado é tratado como desconhecido e
  resolvido pelo reenvio. O controlador mede eleição e reintegração com resolução de 100 ms.
* 27 execuções sem violação são evidência, não prova. A garantia vem do Raft e da Txn atômica com deduplicação.

## 12. Referências

* Ongaro e Ousterhout. *In Search of an Understandable Consensus Algorithm*, 2014. https://raft.github.io/raft.pdf
* etcd v3.5 (versão instalada):
  * FAQ: https://etcd.io/docs/v3.5/faq/
  * garantias da API: https://etcd.io/docs/v3.5/learning/api_guarantees/
  * API: https://etcd.io/docs/v3.5/learning/api/
  * modos de falha: https://etcd.io/docs/v3.5/op-guide/failures/
  * ajuste de desempenho: https://etcd.io/docs/v3.5/tuning/
* Apache ZooKeeper. *Recipes and Solutions*. https://zookeeper.apache.org/doc/r3.9.2/recipes.html
