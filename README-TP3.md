# TP3 — Cluster Store replicado e falhas (BCC362)

Trilha **B4 — etcd como Store didático**, sobre o TP2 (B3, mutex no etcd). O recurso `R` deixa de ser um `sleep`:
cada acesso autorizado pelo Cluster Sync agora **altera um dado replicado em um cluster etcd de 3 membros (Raft)**,
com **deduplicação por `request_id`** no próprio caminho de atualização. Família de falhas escolhida: **F2 — elemento do
Cluster Store**, nos 3 momentos, distinguindo queda do **líder** e de um **seguidor**.

* Código do TP2 preservado: `README.md` continua valendo para o Cluster Sync (mutex, semáforo, verificação do TP2).
* Resultados: [`evidencias/tp3/RESULTADOS.md`](evidencias/tp3/RESULTADOS.md) (tabelas) e
  [`evidencias/tp3/ANALISE.md`](evidencias/tp3/ANALISE.md) (interpretação, base para os slides).
  Em resumo: **27/27 execuções aprovadas** (9 cenários × 3 sementes, 1350 pedidos). Todos foram aplicados uma vez,
  sem efeitos repetidos e sem confirmadas perdidas, e as réplicas convergiram em todas as execuções.

## 1. Arquitetura

```
                       ┌─────────────────────────── appnet (tráfego de cliente) ────────────────────────────┐
 c1 ─► node1 ─┐        │                                                                                    │
 c2 ─► node2 ─┤ acquire│/release      ┌───────────┐          Txn condicional / leitura linearizável         │
 c3 ─► node3 ─┼───────►│──────────────│ etcd-sync │   ┌──────────────┬──────────────┬──────────────┐        │
 c4 ─► node4 ─┤        │              │ 1 membro  │   │   store1     │   store2     │   store3     │◄───────┘
 c5 ─► node5 ─┘        │              │/clustersync/  │  /store/R/   │  /store/R/   │  /store/R/   │
   │                   │              └───────────┘   └──────┬───────┴──────┬───────┴──────┬───────┘
   │ BEGIN/END         │                                     └──── peernet (Raft, porta 2380) ────┘
   └──────────────► observer ◄── /event ── controlador de falhas (tp3_run.py, no host) ◄── hooks dos nós
```

| Papel | Implantação | Namespace | Responsabilidade |
|---|---|---|---|
| **Cluster Sync** | `node1..node5` + `etcd-sync` (1 membro, como no TP2) | `/clustersync/locks/R/…` | **quem** pode escrever em R agora (mutex com lease, fila por `create_revision`) |
| **Cluster Store** | `store1..store3` (3 membros etcd, Raft) | `/store/R/…` | **o que** R vale, o histórico e a deduplicação |
| Observador | `observer` | — | registra BEGIN/END (exclusão mútua) e os eventos do controlador no **mesmo relógio** |
| Controlador de falhas | `scripts/tp3_run.py` (no host) | — | recebe os hooks dos nós, derruba/isola membros, mede eleição e reintegração |

A mesma tecnologia atende Sync e Store, mas **em clusters etcd separados**: uma falha provocada no Store (F2) não
derruba nem altera o mutex, e cada namespace tem um único dono. Os nós do Sync são clientes dos dois.

Duas redes Docker: `appnet` (clientes ↔ nós ↔ observador ↔ porta de cliente 2379 dos três membros) e `peernet` (só o
tráfego Raft entre `store1..3`, nos apelidos `storeX-peer`). **Desconectar um membro da `peernet` isola-o dos outros
membros sem impedir que um nó lhe entregue um pedido.** É assim que se provoca "pedido recebido, ainda não confirmado"
(momentos 2 e 3).

Fluxo de um pedido (`clustersync/node.py` → `clustersync/store.py`):
`REQUEST → acquire(R) → ACQUIRE → BEGIN → ENTER → [leitura linearizável → Txn condicional no Store] → END → EXIT → release(R) → COMMITTED | UNKNOWN`

## 2. O recurso R e a operação de atualização

Estado de R no Store:

| Chave | Conteúdo |
|---|---|
| `/store/R/counter` | contador (número de operações aplicadas) |
| `/store/R/log/<seq:08d>` | histórico observável: a operação de número `seq` foi o pedido `<request_id>` (cliente, nó) |
| `/store/R/applied/<request_id>` | registro de deduplicação: o pedido já foi aplicado, com o `seq` que recebeu |

Cada atualização é **uma única transação condicional** (uma entrada do log Raft, atômica):

```
1) leitura LINEARIZÁVEL de counter  -> valor n, mod_revision m
2) Txn  If   version(applied/<rid>) == 0      # o pedido ainda não foi aplicado (deduplicação)
        AND  mod_revision(counter)  == m      # ninguém escreveu em R desde a leitura (CAS)
        Then put counter = n+1 ; put applied/<rid> = {seq: n+1, ...} ; put log/<n+1> = {request_id: rid, ...}
        Else range applied/<rid> ; range counter
3) succeeded                         -> APPLIED   (efeito novo, seq = n+1)
   falhou e applied/<rid> existe     -> DUPLICATE (já aplicado antes: reenvio ou tentativa de resultado desconhecido)
   falhou e applied/<rid> não existe -> cas_conflict: R mudou entre a leitura e a Txn -> relê e tenta de novo
```

A deduplicação está **no Store**, dentro da mesma transação que aplica o efeito: não depende de memória do nó nem do
cliente. Por isso um reenvio (mesmo `request_id`), por qualquer nó, por qualquer membro, depois de qualquer falha,
nunca gera um segundo incremento. O CAS sobre `mod_revision` impede que uma escrita atrasada, calculada sobre uma
leitura velha, sobrescreva uma escrita mais nova (perda de atualização).

## 3. Contrato de confirmação (`COMMITTED`)

**Critério de confirmação.** O nó responde `COMMITTED` ao cliente **somente depois que o Store respondeu à Txn** com
`APPLIED`, ou com `DUPLICATE` (prova de que uma tentativa anterior do mesmo pedido já está no estado confirmado).
No etcd, a Txn só retorna depois que:

1. a entrada foi gravada no log Raft (**fsync no WAL**) por uma **maioria — 2 de 3 membros**;
2. foi confirmada (`commit index`) pelo líder do mandato `raft_term`;
3. foi aplicada ao estado (MVCC) do membro que respondeu, criando a revisão `revision`.

**O que esse critério garante.** Uma operação `COMMITTED` sobrevive à queda de **qualquer** membro, inclusive do
líder. Pela propriedade de completude do líder do Raft, só pode ser eleito um membro que tem todas as entradas
confirmadas. Ela também sobrevive à queda e reinício de todos os membros, porque o WAL está em disco, nos volumes
`storeX-data`. O critério **não** cobre a perda definitiva dos discos de 2 membros.

**O que acontece sem maioria.** Com 2 de 3 membros fora, nenhuma escrita é confirmada e nenhuma leitura linearizável
responde. O nó tenta até o prazo (`STORE_DEADLINE` = 20 s) e responde **`UNKNOWN`**.

**Timeout = resultado desconhecido**, nunca "não aplicado". Pode ocorrer de três formas:

* timeout de uma tentativa, após 3 s;
* conexão perdida depois do envio da Txn;
* resposta descartada pelo hook de resposta perdida.

Em qualquer dos casos a Txn pode ter sido confirmada. O nó então troca de membro e **reenvia a mesma operação**, com o
mesmo `request_id`. O cliente faz o mesmo se receber `UNKNOWN` ou erro: reenvia o mesmo `request_id` até 20 vezes, com
1 s de pausa. A deduplicação resolve as duas situações: se a tentativa anterior foi aplicada, o reenvio recebe
`DUPLICATE` e o mesmo `seq`; se não foi, o reenvio aplica o efeito uma única vez.

Classificação das tentativas no log (`STORE_ATTEMPT outcome=`):

| `outcome` | Significado |
|---|---|
| `applied` / `duplicate` | resposta do Store recebida: o efeito está no estado confirmado (aplicado agora ou antes) |
| `not_sent` | falhou na leitura, ou a conexão foi recusada: a Txn **não** saiu do nó |
| `unknown` | a Txn foi enviada e a resposta não chegou: timeout, conexão caiu, líder perdido ou `dropped_by_hook` |
| `cas_conflict` | a Txn foi rejeitada porque R mudou desde a leitura; o nó relê e tenta de novo |

## 4. Revisão × commit × leitura

* **Revisão** (`header.revision`): contador MVCC global do etcd. Cada Txn bem-sucedida cria uma revisão nova. O nó
  registra a revisão da escrita, e `applied/<rid>` guarda a `mod_revision` em que o pedido entrou em R. Revisão não é
  `seq`: `seq` é a posição do pedido no histórico de R.
* **Commit** (Raft): o ponto em que a entrada está no WAL da maioria e não pode mais ser perdida. O `raft_term` da
  resposta identifica o mandato do líder que confirmou. Depois de uma eleição, os commits seguintes aparecem com
  `raft_term` maior.
* **Leitura**:
  * **linearizável** é o padrão. O membro confirma com o líder, por *ReadIndex*, que tem o dado mais recente, e por
    isso precisa de quórum. É a leitura usada antes da Txn e no retrato final.
  * **serializável** responde com a cópia local do membro, que pode estar atrasada. Funciona sem quórum. O
    `show_store.py` e o retrato `replicas` em `store_final.json` mostram as duas, e a sondagem do cenário
    `quorum-loss` prova a diferença: a serializável responde com o contador antigo, a linearizável dá
    `Deadline Exceeded`.

## 5. Como o cliente localiza quem pode escrever

Não precisa localizar. Qualquer membro aceita a Txn: um **seguidor encaminha a proposta ao líder** e responde quando
ela foi confirmada e aplicada. Cada nó começa por um membro preferido (`nodeK → store((K−1) mod 3 + 1)`) e, em
qualquer erro, **troca para o próximo membro** e reenvia, com espera de 0,2 → 1,0 s.

O canal gRPC usa *backoff* de reconexão de 200–1000 ms, para voltar rápido a um membro reintegrado. Um membro sem líder
(isolado, ou na minoria) não responde dentro do timeout de 3 s, e o nó passa adiante.

## 6. Configuração das réplicas e versões

| Parâmetro | Valor | Onde |
|---|---|---|
| Membros do Store | 3 (`store1..3`), quórum 2, `--initial-cluster-token tp3-store`, cluster novo a cada execução | `scripts/tp3_compose.py` |
| Heartbeat / eleição Raft | 100 ms / 1000 ms (padrão do etcd, declarados explicitamente) | idem |
| Pre-vote / CheckQuorum | ligado (padrão v3.5): líder isolado deixa de ser líder após ~1 eleição | etcd |
| Durabilidade | fsync do WAL a cada commit (padrão; `--unsafe-no-fsync` **não** usado); volume por membro | idem |
| `--snapshot-count` | 100000 (padrão) | idem |
| etcd do Sync | 1 membro (`etcd-sync`), lease do mutex TTL 10 s | herdado do TP2 |
| Timeout de cada tentativa ao Store | 3 s (`STORE_ATTEMPT_TIMEOUT`) | `node.py` |
| Prazo do nó por pedido | 20 s (`STORE_DEADLINE`), depois responde `UNKNOWN` | `node.py` |
| Reenvio do cliente | até 20 envios (`MAX_SENDS`), 1 s entre eles (`RESEND_WAIT`), mesmo `request_id` | `client.py` |
| Carga | 5 clientes × 10 pedidos, pausa 1–5 s; 5 nós do Sync | `tp3_run.py` |

| Componente | Versão |
|---|---|
| etcd (imagem `quay.io/coreos/etcd`) | v3.5.17 (Store e Sync) |
| Python (imagem `python:3.12-slim`) | 3.12 |
| etcd3 / grpcio / protobuf | 0.12.0 / 1.85.1 / 3.20.3 (`requirements.txt`) |
| Docker + Docker Compose v2 | Docker Desktop no Windows (WSL2) ou Docker Engine no Linux |

O etcd roda **sem autenticação e sem TLS**, numa rede Docker privada: é um ambiente didático. As portas publicadas
no host (23790–23793 e 18080) servem só à inspeção local. **Não há credenciais no repositório**: nenhuma senha,
token ou certificado é necessário para reproduzir.

## 7. Falhas: família F2 (elemento do Cluster Store)

### 7.1 Como cada falha é provocada

* **Queda de processo**: `docker kill tp3-storeX`. O processo morre na hora e o disco (volume) fica preservado.
* **Omissão/isolamento**: `docker network disconnect tp3_peernet tp3-storeX`. O membro continua vivo e aceita
  conexões de cliente, mas não troca mensagens Raft com os outros. Depois de `--hold-s` (1,5 s) o processo isolado é
  derrubado.
* **Reintegração**: depois de `--downtime` (8 s; 25 s em `quorum-loss`), `docker network connect --alias storeX-peer
  tp3_peernet tp3-storeX` e `docker start tp3-storeX`. O membro volta com o próprio WAL e é **alcançado** pelo líder
  (append entries/snapshot). O controlador mede o tempo até os três membros terem o mesmo líder e a mesma revisão
  (`CAUGHT_UP`).

### 7.2 Hooks (pausas controladas) e o seu uso

Cada nó chama o controlador (`FAULT_HOOK_URL`, `POST /hook`) em três pontos de **cada** escrita em R. A chamada é
síncrona: o nó espera a resposta, por isso a falha acontece exatamente naquele ponto.

| Hook | Ponto | Diretivas aceitas |
|---|---|---|
| `before_op` | pedido recebido e mutex obtido, antes de qualquer acesso ao Store | `use_endpoint` |
| `before_txn` | depois da leitura linearizável, antes de enviar a Txn | `use_endpoint` |
| `after_txn` | a Txn retornou do Store, antes de o nó processar a resposta | `drop_response` |

* `use_endpoint=storeX` direciona aquela tentativa a um membro específico, por exemplo o membro que acabou de ser
  isolado.
* `drop_response` descarta a resposta já recebida, **simulando** a perda da resposta na rede depois do commit. A Txn foi
  realmente confirmada pelo Store; só o nó não fica sabendo.
* Sem `FAULT_HOOK_URL`, que é o padrão, os hooks não fazem nada.
* O controlador escolhe a **12ª escrita em R** (`--fault-at`) e registra a linha do tempo em `controller.jsonl`, também
  enviada ao observador (`EVENT`). Os eventos são `FAULT_REQUEST`, `STATE_BEFORE`, `ISOLATE`/`CRASH`, `DIRECTIVE`,
  `LEADER_ELECTED`/`LEADER_KEPT`/`NO_QUORUM`, `QUORUM_PROBE`, `REINTEGRATE` e `CAUGHT_UP`.

### 7.3 Cenários (momentos × papel do membro)

| Cenário | Momento | O que acontece | Resultado esperado |
|---|---|---|---|
| `base` | — | sem falha | referência de latência |
| `m1-leader` | 1: sem operação em andamento | o **líder** cai (`before_op`, antes de qualquer acesso) | eleição (~1 s), o pedido vai a outro membro, nenhuma tentativa desconhecida |
| `m1-follower` | 1 | um **seguidor** cai | sem eleição; a maioria (2) continua; tentativa ao membro caído falha como `not_sent` |
| `m2-leader` | 2: recebido, antes da confirmação | o pedido é entregue a um **seguidor**, que precisa encaminhá-lo ao **líder**; o líder é isolado antes da Txn e cai 1,5 s depois | a Txn fica sem resposta (`unknown`), ocorre eleição, o reenvio aplica o efeito **uma** vez |
| `m2-follower` | 2 | o pedido é entregue a um **seguidor isolado** dos pares, que não consegue encaminhá-lo; o seguidor cai | `unknown` no seguidor; o reenvio a outro membro aplica; o líder é mantido |
| `m3-leader` | 3: durante a escrita/propagação | o **líder** recebe a Txn e a grava no próprio log, mas a propagação é interrompida (isolado); o líder cai | a entrada nunca é confirmada; `unknown`; o novo líder **descarta** a entrada não confirmada; o reenvio aplica uma vez |
| `m3-follower` | 3 | a Txn vai ao **líder**, e um **seguidor** é isolado durante a propagação | o líder confirma com 2 de 3: o efeito **sem tentativa extra**; o seguidor alcança o líder depois |
| `m3-ack-lost` | 3 (resposta perdida) | a Txn é **confirmada pela maioria**; o líder cai e a resposta não chega (`drop_response`) | `unknown`; o reenvio encontra `applied/<rid>` e recebe **`DUPLICATE`** com o mesmo `seq`, sem segundo incremento |
| `quorum-loss` | extensão | caem **2 membros** (líder + seguidor) | sem quórum: escritas e leituras linearizáveis bloqueiam e o nó responde `UNKNOWN` após 20 s; leitura serializável responde (velha); após a reintegração o reenvio aplica uma vez |

## 8. Verificador (`scripts/tp3_verify.py`)

O verificador lê `c*.jsonl`, `node*.jsonl`, `observer.jsonl`, `controller.jsonl` e `store_final.json`. Este último é o
retrato final, feito depois da reintegração e da convergência, com:

* status Raft de cada membro;
* leitura linearizável de R;
* leitura serializável de **cada** réplica, com digest sha256 do conteúdo;
* `HashKV` de cada membro na mesma revisão.

Cada pedido é classificado como `aplicado_uma_vez`, `aplicado_mais_de_uma_vez`, `nao_aplicado` ou `desconhecido`. A
classificação é pelo número de vezes que o `request_id` aparece no **histórico reconstruído** a partir do Store. O
verificador também cruza o pedido com o que o cliente recebeu.

Verificações (APROVADO só se todas passarem; `[AVISO]` não reprova):

1. **Deduplicação**: nenhum pedido aplicado mais de uma vez.
2. **Nenhuma operação `COMMITTED` ausente** do estado recuperado (perdas segundo o contrato).
3. Todos os pedidos planejados confirmados depois da recuperação.
4. **R consistente**: contador = nº de entradas do histórico = nº de registros `applied`, `seq` contíguos (1..n) e
   vínculos `applied ↔ log` corretos.
5. `seq` informado ao cliente no `COMMITTED` = posição do pedido em R.
6. **Réplicas convergentes**: digest, revisão e HashKV iguais nos 3 membros.
7. Exclusão mútua em R (observador): o Cluster Sync continua correto com o Store real.
8. `[AVISO]` aplicados sem confirmação ao cliente. O contrato permite: é o caso "resultado desconhecido".
9. A falha do cenário foi provocada.

Métricas em `summary.json` (e nas tabelas de `RESULTADOS.md`):

* **Carga e efeito**:
  * pedidos concluídos, reenvios do cliente;
  * tentativas no Store: total, extras, desconhecidas, não enviadas;
  * deduplicações, conflitos de CAS;
  * efeitos repetidos, confirmadas perdidas.
* **Latências**: latência do cliente (mediana, p95, máx.; inclui a espera pelo mutex) e latência do Store.
* **Falha**, medida no relógio do observador:
  * **tempo sem atender**: do último `END` bem-sucedido antes da falha ao primeiro depois dela;
  * **recuperação**: da falha ao primeiro `END` bem-sucedido;
  * **eleição**: da falha ao novo líder visto pelos sobreviventes;
  * **reintegração**: da volta do membro até ele alcançar o líder;
  * pedido atingido e a latência dele.
* **Convergência**: contador, revisão e digest por réplica.

## 9. Execução

Pré-requisitos: os do TP2 (`README.md`, seções 3 e 4) e Docker Compose v2. Os comandos partem da raiz do repositório,
com o venv ativo.

```bash
python scripts/tp3_run.py --scenario base          # uma execução (constrói a imagem, sobe, roda, derruba, verifica)
python scripts/tp3_run.py --scenario m3-ack-lost --seed 2
scripts/tp3_series.sh all                          # 9 cenários × sementes 1, 2, 3 (≈ 25 min)
scripts/tp3_series.sh "m2-leader m2-follower" --no-build
python scripts/tp3_collect.py                      # copia evidências para evidencias/tp3/ e gera RESULTADOS.md
python scripts/tp3_verify.py logs/<execução>       # reverifica uma execução já feita
```

* Cada execução cria `logs/tp3-<data>-<cenário>-s<semente>/` (ignorada pelo git) com `run_config.json`, `controller.jsonl`,
  `observer.jsonl`, `node*.jsonl`, `c*.jsonl`, `store_final.json` e `summary.json`.
* Opções úteis: `--requests`, `--fault-at`, `--hold-s`, `--downtime`, `--quorum-downtime`, `--attempt-timeout`,
  `--store-deadline`, `--keep` (não derruba os contêineres) e `--no-build` (reusa a imagem `tp2-etcd-sync:latest`).
* O controlador escuta a porta 17000 do host. Os contêineres chegam a ele por `host.docker.internal`
  (`extra_hosts: host-gateway`).

**Demonstração ao vivo** (segundo terminal):

```bash
python scripts/show_store.py --watch    # papel, term, raft_idx, revisão e contador LOCAL de cada réplica + leitura linearizável
```

Falhas à mão, com `docker compose -f docker-compose.tp3.yml up -d` (topologia versionada: 5 nós, 5 clientes, sem
hooks), ou com `tp3_run.py --keep`:

```bash
docker exec tp3-store1 etcdctl --endpoints=store1:2379,store2:2379,store3:2379 endpoint status -w table
docker exec tp3-store1 etcdctl get --prefix /store/R/log/
docker kill tp3-store2                                               # queda
docker network disconnect tp3_peernet tp3-store3                     # isolamento (omissão)
docker network connect --alias store3-peer tp3_peernet tp3-store3    # reintegração (rede)
docker start tp3-store2                                              # reintegração (processo)
```

`python scripts/tp3_compose.py --nodes 5 --clients 5 > docker-compose.tp3.yml` regenera a topologia versionada.
`tp3_run.py` gera a sua cópia em `docker-compose.tp3.generated.yml`, ignorada pelo git.

## 10. Família não escolhida (F1, elemento do Cluster Sync): limitações

A família F2 não exercita as falhas do Sync. O que acontece nelas, com o código atual:

* **Perda de autorização / expiração de sessão.** Suponha que o nó dono do mutex pare por mais que o TTL do lease
  (10 s), por exemplo por pausa de GC, partição do `etcd-sync` ou SIGSTOP. A chave dele é apagada e o sucessor entra. O
  nó antigo não percebe enquanto não consulta o etcd: ele ainda "acha" que tem o mutex, e a exclusão mútua do Sync é
  violada. O observador acusaria a sobreposição.
* **Escrita atrasada no Store.** Mesmo nesse caso, o Store **não perde atualizações**. A escrita atrasada carrega o
  `mod_revision` da leitura antiga, o CAS falha (`cas_conflict`) e o nó relê antes de aplicar. A deduplicação garante
  no máximo um efeito por `request_id`. Isso protege o **dado** (sem *lost update*), mas **não** é fencing de
  autorização: depois de reler, o nó antigo aplica a operação mesmo sem o mutex.
* **Fencing completo (não implementado).** Usar como época o `create_revision` da chave do mutex, que é monotônico no
  `etcd-sync`, guardar em `/store/R/epoch` a maior época já vista e acrescentar à Txn
  `If value(/store/R/epoch) <= minha_época Then … put epoch = minha_época`. Um dono antigo, com época menor, seria
  rejeitado pelo Store mesmo depois de reler. Como Sync e Store estão em clusters diferentes, a verificação tem de ser
  feita assim, no Store, e não com uma comparação na chave do lock.
* **Queda do próprio `etcd-sync`.** Com 1 membro, ele é ponto único de falha: o Sync para inteiro, embora R continue
  íntegro e disponível no Store. Um `etcd-sync` com 3 membros teria o mesmo comportamento de eleição mostrado na F2.
* **Queda de um nó com o mutex.** O lease expira em até 10 s e a fila anda. O pedido daquele nó fica sem resposta, e o
  cliente reenvia o mesmo `request_id`. Se o nó tiver caído depois da Txn, o reenvio recebe `DUPLICATE`. Esse caminho
  é o mesmo exercitado por `m3-ack-lost`.

## 11. Hipóteses e limites

* Falhas por **queda** (crash-stop com reinício e disco preservado) e por **omissão** (isolamento de rede). Sem falhas
  bizantinas, corrupção de disco ou perda definitiva de disco.
* Todos os contêineres rodam **no mesmo host**. Isso vale para falhas de processo e de rede entre membros, mas **não
  demonstra tolerância à perda do host**, porque os 3 membros compartilham máquina, disco e relógio.
* Relógios: as durações de falha são medidas no relógio monotônico do observador. Latências são medidas no relógio de
  cada processo. Nenhuma decisão do sistema depende de relógio sincronizado.
* **Temporizadores e as suas limitações.**
  * O *heartbeat* de 100 ms faz o papel de PING do Raft.
  * Um seguidor só suspeita do líder depois do *election timeout*: 1000 ms, aleatorizado pelo etcd entre 1× e 2×.
    Antes disso, um líder morto ainda "parece" líder.
  * O timeout de 3 s por tentativa **não distingue** um membro lento de um morto, nem um pedido perdido de uma resposta
    perdida. Por isso o resultado é tratado como desconhecido e resolvido pelo reenvio com deduplicação.
  * O controlador consulta o status dos membros a cada 100 ms, e essa é a resolução das medidas de eleição e de
    reintegração.
* `COMMITTED` = efeito durável na maioria do Store (seção 3). `UNKNOWN` não é falha do contrato: é a resposta honesta
  quando a confirmação não pôde ser obtida, e o reenvio do mesmo `request_id` a resolve.
* Cada execução usa 50 pedidos e uma falha. A ausência de violação em 27 execuções é evidência, não prova. A prova de
  segurança vem do Raft (completude do líder) e da Txn atômica com deduplicação.

## 12. Estrutura (arquivos novos ou alterados no TP3)

```
clustersync/store.py      Cluster Store: StoreClient (Txn condicional + dedup + reenvio), inspeção das réplicas
clustersync/node.py       StoreSection (seção crítica real), FaultHook, resposta COMMITTED/UNKNOWN
clustersync/client.py     reenvio do mesmo request_id até COMMITTED
clustersync/observer.py   END com outcome/seq do Store; POST /event (linha do tempo do controlador)
scripts/tp3_compose.py    topologia (etcd-sync + store1..3 + observer + nós + clientes, redes appnet/peernet)
scripts/tp3_run.py        orquestrador + controlador de falhas (hooks, queda, isolamento, reintegração, retrato final)
scripts/tp3_verify.py     verificador e métricas do TP3
scripts/tp3_series.sh     3 repetições de cada cenário
scripts/tp3_collect.py    evidências e evidencias/tp3/RESULTADOS.md
scripts/show_store.py     estado das réplicas ao vivo
docker-compose.tp3.yml    topologia versionada (5 nós × 5 clientes)
evidencias/tp3/           summary/store_final/controller/observer de todas as repetições; logs completos da semente 1
```

## 13. Referências

Documentação da **versão instalada** (etcd v3.5), que fundamenta o comportamento descrito neste README:

* [1] Ongaro e Ousterhout. *In Search of an Understandable Consensus Algorithm*, 2014. https://raft.github.io/raft.pdf
  (eleição, regra de voto pelo log mais atualizado, completude do líder, commit por maioria).
* [6] etcd. FAQ (citada no enunciado, v3.6). https://etcd.io/docs/v3.6/faq/. Equivalente da versão instalada:
  https://etcd.io/docs/v3.5/faq/ (tamanho do cluster, quórum e tolerância a falhas, temporizadores).
* etcd v3.5. *KV API guarantees* (atomicidade, durabilidade, linearizável × serializável).
  https://etcd.io/docs/v3.5/learning/api_guarantees/
* etcd v3.5. *etcd API* (Txn, Compare em `version`/`mod_revision`, `header.revision`/`raft_term`).
  https://etcd.io/docs/v3.5/learning/api/
* etcd v3.5. *Failure modes* (queda do líder, de seguidores e da maioria). https://etcd.io/docs/v3.5/op-guide/failures/
* etcd v3.5. *Tuning* (`--heartbeat-interval`, `--election-timeout`, `--snapshot-count`).
  https://etcd.io/docs/v3.5/tuning/
* etcd v3.5. *Configuration flags* (`--pre-vote`, `--unsafe-no-fsync`, `--initial-cluster`).
  https://etcd.io/docs/v3.5/op-guide/configuration/
* [9] Apache ZooKeeper. *Recipes and Solutions* (locks e a necessidade de fencing).
  https://zookeeper.apache.org/doc/r3.9.2/recipes.html
