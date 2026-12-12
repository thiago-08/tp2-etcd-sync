# TP3 — Análise dos resultados (etcd como Cluster Store, família F2)

Base para os slides e para a discussão do seminário. Os números vêm de [`RESULTADOS.md`](RESULTADOS.md), gerado pelo
`scripts/tp3_collect.py` a partir dos `summary.json` de cada repetição. A configuração e o contrato estão em
[`README-TP3.md`](../../README-TP3.md).

## 1. Resumo

* **27 execuções** (9 cenários × sementes 1, 2, 3), cada uma com 5 clientes × 10 pedidos: **1350 pedidos, todos
  APROVADOS pelo verificador**.
  * Os 1350 terminaram `aplicado_uma_vez` no estado recuperado de R.
  * **0 efeitos repetidos** e **0 operações confirmadas ausentes** depois da recuperação.
  * **Réplicas convergentes em 27/27**: mesmo conteúdo de R, mesma revisão e mesmo `HashKV` nos 3 membros.
  * 0 sobreposições no observador: o mutex do Sync continua correto com o Store real.
* Nas falhas houve:
  * 12 tentativas com resultado desconhecido;
  * 80 tentativas que não chegaram a enviar a Txn;
  * 3 deduplicações (`DUPLICATE` no `m3-ack-lost`);
  * 3 reenvios do cliente (`quorum-loss`, depois de `UNKNOWN`);
  * 0 conflitos de CAS. Com o mutex do Sync, ninguém escreve em R entre a leitura e a Txn.

| Cenário | Recuperação (s) | Sem atender (s) | Eleição (s) | Latência máx. do cliente (s) | Tentativas desconhecidas | Dedup. | Resultado do pedido da falha |
|---|---|---|---|---|---|---|---|
| `base` | — | — (maior intervalo normal entre commits: 1,7–2,3) | — | 0,09–0,10 | 0 | 0 | — |
| `m1-leader` | 1,23 | 2,26 | 1,06 | 1,40–1,87 | 0 | 0 | aplicado na 2ª tentativa, mandato 3 |
| `m1-follower` | 0,28 | 1,32 | (líder mantido) | 0,57–0,73 | 0 | 0 | aplicado (1ª ou 2ª tentativa), mandato 2 |
| `m2-leader` | **3,35** | 4,24 | 1,41 | 3,31–4,03 | 1 | 0 | `unknown` → reenvio **APPLIED**, mandato 3 |
| `m2-follower` | 1,74 | 2,65 | (líder mantido) | 1,84–1,95 | 1 | 0 | `unknown` → reenvio **APPLIED**, mandato 2 |
| `m3-leader` | 1,74 | 2,60 | 1,04 | 1,87–2,12 | 1 | 0 | `unknown` → reenvio **APPLIED**, mandato 3 |
| `m3-follower` | **0,01** | 0,90 | (líder mantido) | 0,30–0,44 | 0 | 0 | confirmado na 1ª tentativa com 2 de 3 |
| `m3-ack-lost` | 1,01 | 2,10 | 0,86 | 1,23–1,64 | 1 | **1** | `unknown` → reenvio **DUPLICATE** (mesmo seq 12) |
| `quorum-loss` | **25,80** | 27,04 | (sem quórum) | 26,5–26,9 | 0 | 0 | `UNKNOWN` ao cliente após 20 s → reenvio do cliente aplica (seq 16) |

Médias das 3 sementes, exceto as faixas. Recuperação = da falha ao primeiro `END` bem-sucedido. Sem atender = do
último `END` antes da falha ao primeiro depois dela, que inclui a pausa natural da carga. A latência mediana do cliente
ficou em ≈ 0,02 s em **todos** os cenários: a falha atinge poucos pedidos.

## 2. O que cada cenário mostrou

### Referência (`base`)
Cada escrita custa uma leitura linearizável mais uma Txn, ≈ 5–10 ms no Store. A latência do cliente tem mediana de
0,016–0,017 s e p95 de 0,07 s. O maior intervalo entre dois commits consecutivos (1,7–2,3 s) vem da pausa de 1–5 s dos
clientes. Esse é o "ruído" que entra no *tempo sem atender* dos outros cenários.

### Momento 1 — sem operação em andamento
* **`m1-leader`.**
  * O líder cai no `before_op`, antes de o pedido tocar o Store. A tentativa do nó a um seguidor fica parada na
    leitura linearizável, que precisa de líder, e termina com `etcdserver: leader changed` (≈ 0,94 s).
  * A tentativa é classificada `not_sent`, porque a Txn nunca saiu. Na 2ª tentativa, o pedido é aplicado no novo mandato
    (`raft_term` 3).
  * Eleição em 0,93–1,23 s, coerente com o *election timeout* de 1 s.
  * Recuperação em ≈ 1,2 s. Não há resultado desconhecido: sem Txn em voo, não há o que duvidar.
* **`m1-follower`.**
  * Sem eleição. Quando o nó estava apontado para o seguidor que caiu, a tentativa falha em ≈ 0,2 s (conexão recusada,
    `not_sent`) e a seguinte é aplicada. Quando estava apontado para outro membro, nem percebe a falha (semente 2:
    recuperação 0,009 s).
  * A maioria (2 de 3) continua confirmando.

### Momento 2 — pedido recebido, antes da confirmação
* **`m2-leader`.**
  * O pedido chegou a um seguidor saudável. O líder foi isolado dos pares antes da Txn, e o seguidor encaminhou a
    proposta a um líder que não a recebe.
  * A Txn ficou sem resposta até o timeout da tentativa: 3,1 s, com `request timed out` ou `Deadline Exceeded`. Resultado
    **desconhecido**.
  * Enquanto isso, os dois seguidores elegeram um novo líder (0,9–1,9 s). O reenvio foi **APPLIED** no mandato 3, não
    `DUPLICATE`: a proposta perdida nunca entrou no log confirmado.
  * **É o cenário de maior recuperação (3,35 s), e quem a determina é o timeout de 3 s do nó, não a eleição.** Um timeout
    menor reduziria a indisponibilidade, mas classificaria como desconhecidas escritas apenas lentas.
* **`m2-follower`.**
  * O pedido chegou a um seguidor isolado, que não tem como encaminhá-lo. A tentativa durou até o seguidor ser
    derrubado (*hold* de 1,5 s): `Socket closed`, `unknown`.
  * O reenvio a outro membro foi **APPLIED**, no mesmo mandato 2, sem eleição. Recuperação de 1,74 s ≈ *hold* + reenvio.

### Momento 3 — durante a escrita ou a propagação
* **`m3-leader`.**
  * A Txn foi entregue ao líder já isolado. Ele a grava no próprio log, mas não consegue replicá-la.
  * O nó fica sem resposta até a queda (1,6 s, `unknown`). Os outros dois elegem um líder (≈ 1,0 s), e o reenvio é
    **APPLIED** no mandato 3.
  * A entrada que estava só no log do líder antigo **não foi confirmada e foi descartada**. A prova é que o reenvio não
    encontrou `applied/<rid>` e que, depois da reintegração, o antigo líder converge para o mesmo `HashKV`, com o pedido
    uma única vez.
* **`m3-follower`.**
  * Um seguidor é isolado no momento da Txn, enviada ao líder. O líder confirma com a outra réplica (2 de 3) na
    1ª tentativa.
  * A latência de 0,10–0,12 s desse pedido é, na maior parte, o tempo do comando Docker executado dentro do hook.
  * **A falha de uma réplica secundária durante a propagação é transparente para o cliente.** O seguidor recebe as
    entradas que perdeu ao voltar (alcance em 0,06–0,41 s).
* **`m3-ack-lost` (resposta perdida).**
  * A Txn foi **confirmada** pela maioria (revisão 13, seq 12) e o líder caiu. A resposta foi descartada pelo hook,
    como se a conexão tivesse caído.
  * Para o nó, a situação é idêntica à do `m3-leader`: `unknown`.
  * O reenvio, no novo mandato, encontrou `applied/<rid>` e recebeu **`DUPLICATE` com o mesmo seq 12 e a revisão
    original 13**. O cliente recebeu `COMMITTED` com o mesmo seq, e R tem o pedido uma única vez.
  * É o caso que justifica a deduplicação no Store: **sem ela, o mesmo reenvio teria incrementado R duas vezes**.

### Extensão — perda de 2 membros (`quorum-loss`)
* **Sem quórum, nada é aceito.**
  * Caem o líder e um seguidor. O sobrevivente não consegue eleger ninguém, porque precisa de 2 votos.
  * A sondagem 2 s depois da queda mostra a leitura **serializável** respondendo (contador 11, revisão 12, cópia local)
    e a **linearizável** com `Deadline Exceeded`. As escritas também não são aceitas.
* **O nó responde `UNKNOWN` sem ter enviado nenhuma Txn.**
  * As tentativas do nó atingido (13–14) falham todas na leitura linearizável, ou seja, são `not_sent`.
  * Ao fim do prazo de 20 s, o nó responde `UNKNOWN` ao cliente.
  * Aqui o nó poderia saber que nada foi aplicado. Ainda assim responde `UNKNOWN`, que é o conservador e é coberto pelo
    contrato.
* **O cliente reenvia e a fila espera.**
  * O cliente reenvia o mesmo `request_id` depois de 1 s.
  * Os outros nós, na fila do mutex, esperam. O Sync continua funcionando, e é o Store que bloqueia.
* **Recuperação depois da reintegração.**
  * Com os membros de volta, 25 s depois da queda, o quórum volta, os pedidos represados são aplicados e o reenvio
    entra com seq 16.
  * Recuperação de 25,8 s, determinada pelo tempo em que a maioria ficou fora, não por um parâmetro do etcd.
  * **Bloquear foi o comportamento correto**: nenhuma escrita foi aceita pela minoria, nenhuma confirmada se perdeu e
    nada se repetiu.

## 3. Líder × seguidor

| Papel do membro que falha | Eleição | Recuperação típica | Por quê |
|---|---|---|---|
| **Seguidor** (`m1-follower`, `m2-follower`, `m3-follower`) | não | 0,01–1,7 s | a maioria (líder + 1) continua confirmando; o custo é só o pedido que estava naquele membro (conexão recusada ou `unknown` até a queda) |
| **Líder** (`m1-leader`, `m2-leader`, `m3-leader`, `m3-ack-lost`) | sim, 0,8–1,9 s (*election timeout* 1 s, aleatorizado) | 1,0–3,4 s | ninguém confirma até haver novo líder; o pedido em voo fica desconhecido e é resolvido no novo mandato (`raft_term` 2 → 3) |

* A queda de um seguidor nunca mudou o mandato: todos os commits ficaram no `raft_term` 2.
* A queda do líder sempre produziu `raft_term` 3. A eleição ficou entre 0,82 e 1,86 s: o *election timeout* de 1 s,
  aleatorizado pelo etcd, mais a resolução de 100 ms do controlador.
* Em todos os cenários, o membro reintegrado alcançou o líder em 0,06–1,0 s (média por cenário de 0,23–0,81 s). O
  estado de R é pequeno e o WAL do membro estava preservado.

## 4. Relação com o protocolo, as confirmações e a persistência

* **Por que nenhuma confirmada se perdeu.**
  * O `COMMITTED` só sai depois que a Txn retornou. No etcd isso significa entrada no WAL (com fsync) de 2 de 3
    membros.
  * Qualquer maioria futura tem pelo menos um membro com a entrada. Pela regra de eleição do Raft (o voto só vai a quem
    tem o log pelo menos tão atualizado), o novo líder a contém.
  * Por isso as quedas de líder (`m1-leader`, `m2-leader`, `m3-leader`, `m3-ack-lost`) não apagaram nenhuma operação
    confirmada.
* **Por que nenhum efeito se repetiu.**
  * O registro `applied/<rid>` é criado **na mesma transação** que incrementa o contador e grava o histórico.
  * Ou as três escritas entram juntas no log Raft, ou nenhuma entra.
  * Um reenvio só aplica se `applied/<rid>` não existir. Por isso a tentativa de resultado desconhecido do
    `m3-ack-lost`, que na verdade tinha sido confirmada, virou `DUPLICATE` em vez de um segundo incremento.
* **Por que o pedido do `m3-leader` foi aplicado pelo reenvio, e não duplicado.**
  * O líder isolado gravou a entrada só no próprio log e não conseguiu replicá-la. Sem quórum, ela nunca foi
    confirmada.
  * O novo líder foi eleito pelos dois membros que não a tinham. Quando o antigo líder voltou, a entrada não confirmada
    foi **sobrescrita** pelo log do novo líder.
  * O reenvio encontrou `applied/<rid>` inexistente e aplicou o efeito uma única vez, num mandato (`raft_term`) maior.
* **Convergência.** Depois da reintegração, o membro que voltou recebe as entradas que perdeu, por *append entries*
  do líder, e reaplica-as. As 3 réplicas terminaram com o mesmo conteúdo de R, a mesma revisão e o mesmo `HashKV` em
  todas as execuções. O tempo de alcance foi de poucas centenas de milissegundos, porque o estado é pequeno e o
  WAL/snapshot do membro está preservado no volume.
* **Disponibilidade × segurança.**
  * Com 1 membro fora, o serviço continua: o quórum é de 2.
  * Com 2 fora (`quorum-loss`), o etcd **prefere bloquear**: escritas e leituras linearizáveis não respondem, o nó
    devolve `UNKNOWN` ao fim do prazo de 20 s e o cliente reenvia.
  * Nenhuma escrita foi aceita pela minoria. A leitura serializável continuou respondendo com o estado local, que pode
    estar velho: é a única forma de ler sem quórum, e não tem garantia de atualidade.

## 5. Questões para discussão

* **Quando uma operação pode ser confirmada?** Quando a Txn retorna do etcd: a entrada está no WAL de uma maioria (2
  de 3), foi confirmada pelo líder do mandato e aplicada no membro que respondeu. Antes disso o nó não responde
  `COMMITTED`. Se a resposta não vier, o resultado é desconhecido.
* **Qual réplica pode responder a uma leitura?** Qualquer membro, mas só uma leitura **linearizável** garante o valor
  mais recente: o membro confirma com o líder, via *ReadIndex*, o que exige quórum. A leitura **serializável** é
  respondida pela cópia local de qualquer membro, inclusive sem quórum (sondagem do `quorum-loss`: contador 11), e pode
  estar atrasada. O sistema usa a linearizável antes de cada Txn e no retrato final.
* **Uma escrita confirmada pode desaparecer?** Não, dentro do modelo de falhas: queda de até 1 membro com o disco
  preservado. A eleição só escolhe quem tem o log confirmado. Medido: 0 confirmadas ausentes em 27 execuções, incluindo
  4 cenários de queda do líder. Desapareceria se se perdessem definitivamente os discos de 2 membros, ou com
  `--unsafe-no-fsync` e queda do host. Também não está coberta a perda do próprio host, onde estão os 3 contêineres.
* **Como distinguir pedido perdido de resposta perdida?** O nó não distingue: nos dois casos vê um timeout ou uma
  conexão caída (`m3-leader` × `m3-ack-lost` são idênticos do ponto de vista do nó). Quem distingue é o **Store, pelo
  `request_id`**: o reenvio recebe `APPLIED` se o pedido se perdeu (`m2-*`, `m3-leader`) ou `DUPLICATE`, com o seq
  original, se só a resposta se perdeu (`m3-ack-lost`).
* **O que impede um pedido repetido de produzir dois efeitos?** A condição `version(applied/<rid>) == 0` na **mesma
  transação** que incrementa o contador e grava o histórico. Como a Txn é uma única entrada do log Raft, não existe
  estado em que o incremento entrou e o registro de deduplicação não, nem o contrário.
* **Quem está autorizado a escrever após a troca de líder?** No Store, só o novo líder propõe entradas. O antigo, ao
  voltar, vê um mandato maior, vira seguidor e tem a sua entrada não confirmada sobrescrita (`m3-leader`). Um líder
  isolado deixa de se considerar líder por *CheckQuorum*. Na aplicação, só o nó dono do mutex no `etcd-sync` escreve
  em R. O CAS em `mod_revision` impede que uma escrita calculada sobre leitura velha sobrescreva uma mais nova. O
  fencing por época do lock fica descrito no `README-TP3.md`, seção 10.
* **Qual é o efeito de perder uma réplica, o primário ou a maioria?**
  * **Uma réplica (seguidor):** nenhuma interrupção perceptível, porque a maioria continua (recuperação de 0,01–1,7 s,
    só o pedido que estava nela).
  * **O líder:** cerca de 1 s sem confirmações, até a eleição, mais o timeout do pedido em voo (1,0–3,4 s). Nada
    confirmado se perde.
  * **A maioria:** o Store bloqueia escritas e leituras linearizáveis até a reintegração (≈ 26 s nos experimentos). A
    aplicação responde `UNKNOWN` e o cliente reenvia, sem perda e sem duplicação.

## 6. Limitações e ameaças à validade

* **Mesmo host.** Os 3 membros rodam como contêineres no mesmo host. As falhas são de processo (`docker kill`) e de
  rede entre membros (`docker network disconnect`). Não há demonstração de tolerância à perda do host ou do disco.
* **Falhas provocadas num ponto escolhido.** Os hooks escolhem a 12ª escrita e o ponto exato (antes da operação, antes
  da Txn, depois da Txn). Isso torna os momentos reproduzíveis, mas não explora todas as intercalações possíveis. O
  `m3-ack-lost` **simula** a perda da resposta descartando-a no nó: a Txn foi realmente confirmada pelo Store.
* **Carga pequena.** São 50 pedidos por execução, com pausa de 1–5 s, e a falha atinge um único pedido em andamento.
  Os demais nós em geral estão pensando ou na fila do mutex. Com carga maior, mais pedidos ficariam com resultado
  desconhecido ao mesmo tempo; o mecanismo é o mesmo.
* **Medidas de tempo.** A eleição e a reintegração são medidas pelo controlador, consultando o status dos membros a
  cada 100 ms. A recuperação e o tempo sem atender usam os `END` no relógio do observador. O tempo sem atender inclui
  a pausa natural entre pedidos (1–5 s) e, por isso, é limitado por baixo pela carga, não só pela falha.
* **Família F1 não estudada.** O mutex continua num `etcd-sync` de 1 membro. Perda de autorização, expiração de sessão
  e fencing por época estão discutidos no `README-TP3.md`, seção 10, sem experimento.
