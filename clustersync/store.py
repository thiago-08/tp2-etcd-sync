"""Cluster Store do TP3: o recurso R real, replicado em um cluster etcd de 3 membros (Raft).

Responsabilidades separadas (cada uma num etcd diferente):
  * Cluster Sync  -> etcd-sync (1 membro, herdado do TP2): quem pode escrever em R agora (mutex).
                     Namespace /clustersync/locks/R/..., /clustersync/sessions/...
  * Cluster Store -> etcd-store (store1, store2, store3): o que R vale e como chegou lá.
                     Namespace /store/R/...

Estado de R no Store
  /store/R/counter            contador (texto com o inteiro)
  /store/R/applied/<rid>      registro de deduplicação: o pedido <rid> já foi aplicado (seq, nó, ...)
  /store/R/log/<seq:08d>      histórico: a operação de número seq foi o pedido <rid>

Atualização de R = UMA transação condicional (atômica, passa pelo Raft como uma única entrada do log):
  1) leitura LINEARIZÁVEL do contador: valor n e mod_revision m (revisão da última escrita nele)
  2) Txn
       If   version(applied/<rid>) == 0        -> o pedido ainda não foi aplicado (deduplicação)
       AND  mod_revision(counter)  == m        -> ninguém escreveu em R desde a leitura (CAS / fencing)
       Then put counter = n+1 ; put applied/<rid> ; put log/<n+1>
       Else range applied/<rid> ; range counter
  3) resultado
       succeeded                      -> APPLIED   (efeito novo, seq = n+1)
       falhou e applied/<rid> existe  -> DUPLICATE (o pedido já tinha sido aplicado: reenvio ou tentativa
                                                    anterior cujo resultado ficou desconhecido)
       falhou e applied/<rid> não existe -> o contador mudou entre a leitura e a Txn (escrita atrasada de outra
                                            tentativa): relê e tenta de novo

Revisão x commit x leitura (o que aparece nos logs)
  * revision   : contador MVCC do etcd (header.revision). Cada Txn bem-sucedida cria UMA revisão nova.
  * commit     : a Txn só retorna depois que a entrada do log Raft foi gravada (fsync no WAL) por uma MAIORIA
                 (2 de 3) e aplicada no membro que respondeu. raft_term = mandato do líder que a confirmou.
  * leitura    : linearizável (padrão; confirma com o líder/quórum que o dado é o mais recente) ou
                 serializável (responde só com o estado local do membro, pode estar desatualizada).

Como o cliente localiza quem pode escrever: não precisa. Qualquer membro aceita a Txn; um seguidor encaminha a
proposta ao líder (Raft) e responde quando a entrada foi confirmada e aplicada. Se o membro contatado não
responde ou não tem líder, o cliente troca de endpoint e reenvia a MESMA operação (mesmo request_id).
"""
import grpc
import hashlib
import json
import time
from dataclasses import dataclass, field

import etcd3
from etcd3 import etcdrpc

STORE_ROOT = "/store/R"
COUNTER = f"{STORE_ROOT}/counter"
APPLIED = f"{STORE_ROOT}/applied/"
LOG = f"{STORE_ROOT}/log/"

GRPC_OPTIONS = [  # reconexão rápida quando um membro volta (o padrão do gRPC pode esperar até 120 s)
    ("grpc.initial_reconnect_backoff_ms", 200),
    ("grpc.min_reconnect_backoff_ms", 200),
    ("grpc.max_reconnect_backoff_ms", 1000),
]


def _b(s: str) -> bytes:
    return s.encode()


def _prefix_end(prefix: str) -> bytes:
    return etcd3.utils.increment_last_byte(_b(prefix))


def classify_error(exc: grpc.RpcError, phase: str) -> str:
    """not_sent: a escrita certamente não foi enviada (falha na leitura prévia ou conexão recusada).
    unknown : a Txn foi enviada e não sabemos se foi aplicada (timeout, conexão caiu, líder mudou...)."""
    if phase == "read":
        return "not_sent"
    details = (exc.details() or "").lower()
    if exc.code() == grpc.StatusCode.UNAVAILABLE and (
            "connection refused" in details or "dns resolution failed" in details
            or "failed to connect" in details or "name resolution" in details):
        return "not_sent"
    return "unknown"


@dataclass
class Endpoint:
    name: str
    host: str
    port: int
    client: object = None

    def get(self):
        if self.client is None:
            self.client = etcd3.client(host=self.host, port=self.port, grpc_options=GRPC_OPTIONS)
        return self.client


def parse_endpoints(spec: str) -> list[Endpoint]:
    """'store1:2379,store2:2379' -> [Endpoint('store1',...), ...]; aceita nome=host:porta."""
    out = []
    for item in [s.strip() for s in spec.split(",") if s.strip()]:
        name, _, addr = item.rpartition("=")
        host, _, port = addr.partition(":")
        out.append(Endpoint(name or host, host, int(port or 2379)))
    return out


@dataclass
class StoreResult:
    status: str                    # APPLIED | DUPLICATE | UNKNOWN
    seq: int | None = None         # posição de R em que o pedido foi aplicado
    counter: int | None = None
    revision: int | None = None    # revisão MVCC da Txn (ou do registro applied, no DUPLICATE)
    raft_term: int | None = None
    member_id: str | None = None   # membro que respondeu (hex)
    endpoint: str | None = None
    attempts: int = 0
    unknown_attempts: int = 0      # tentativas cuja Txn foi enviada e o resultado ficou desconhecido
    endpoints: list = field(default_factory=list)
    total_s: float = 0.0


class StoreClient:
    """Acesso de UM nó do Cluster Sync ao Cluster Store: endpoint preferido + failover."""

    def __init__(self, endpoints: list[Endpoint], preferred: int, log, node_id: str,
                 attempt_timeout: float = 3.0, deadline: float = 20.0):
        self.eps = endpoints
        self.cur = preferred % len(endpoints)
        self.log = log
        self.node_id = node_id
        self.attempt_timeout = attempt_timeout
        self.deadline = deadline

    # ------------------------------------------------------------ chamadas gRPC
    def _range(self, ep: Endpoint, key: str, serializable=False):
        req = etcdrpc.RangeRequest(key=_b(key), serializable=serializable)
        return ep.get().kvstub.Range(req, self.attempt_timeout)

    def _txn(self, ep: Endpoint, rid: str, n: int, m: int, record: dict):
        applied_key, seq = APPLIED + rid, n + 1
        cmp = [
            etcdrpc.Compare(key=_b(applied_key), target=etcdrpc.Compare.VERSION,
                            result=etcdrpc.Compare.EQUAL, version=0),
            etcdrpc.Compare(key=_b(COUNTER), target=etcdrpc.Compare.MOD,
                            result=etcdrpc.Compare.EQUAL, mod_revision=m),
        ]
        rec = json.dumps({**record, "seq": seq})
        success = [
            etcdrpc.RequestOp(request_put=etcdrpc.PutRequest(key=_b(COUNTER), value=_b(str(seq)))),
            etcdrpc.RequestOp(request_put=etcdrpc.PutRequest(key=_b(applied_key), value=_b(rec))),
            etcdrpc.RequestOp(request_put=etcdrpc.PutRequest(
                key=_b(f"{LOG}{seq:08d}"), value=_b(json.dumps({**record, "seq": seq})))),
        ]
        failure = [
            etcdrpc.RequestOp(request_range=etcdrpc.RangeRequest(key=_b(applied_key))),
            etcdrpc.RequestOp(request_range=etcdrpc.RangeRequest(key=_b(COUNTER))),
        ]
        req = etcdrpc.TxnRequest(compare=cmp, success=success, failure=failure)
        return ep.get().kvstub.Txn(req, self.attempt_timeout)

    # ---------------------------------------------------------------- operação
    def apply_increment(self, rid: str, client_id: str, hook=None) -> StoreResult:
        """Incrementa R uma única vez para o pedido rid, com reenvio da MESMA operação em caso de falha.
        hook(phase, **info) -> dict de diretivas (só usado pelos experimentos de falha)."""
        hook = hook or (lambda *a, **k: {})
        res = StoreResult(status="UNKNOWN")
        t0 = time.monotonic()
        backoff = 0.2
        while True:
            res.attempts += 1
            first = res.attempts == 1
            if first:
                d = hook("before_op", request_id=rid, endpoint=self.eps[self.cur].name)
                self._steer(d)
            ep = self.eps[self.cur]
            res.endpoints.append(ep.name)
            phase, ta = "read", time.monotonic()
            info = {"request_id": rid, "attempt": res.attempts, "endpoint": ep.name}
            try:
                r = self._range(ep, COUNTER)                      # leitura linearizável
                n = int(r.kvs[0].value) if r.kvs else 0
                m = r.kvs[0].mod_revision if r.kvs else 0
                info.update(counter_read=n, counter_mod_rev=m, read_rev=r.header.revision,
                            read_member=f"{r.header.member_id:x}")
                if first:
                    d = hook("before_txn", request_id=rid, endpoint=ep.name)
                    if self._steer(d):
                        ep = self.eps[self.cur]
                        info["endpoint"] = ep.name
                        res.endpoints[-1] = ep.name
                phase = "txn"
                record = {"request_id": rid, "client": client_id, "node": self.node_id}
                t = self._txn(ep, rid, n, m, record)
                hdr = t.header
                info.update(member=f"{hdr.member_id:x}", revision=hdr.revision, raft_term=hdr.raft_term,
                            latency_s=round(time.monotonic() - ta, 6))
                if first and hook("after_txn", request_id=rid, endpoint=ep.name,
                                  succeeded=t.succeeded).get("drop_response"):
                    # hook do experimento "resposta perdida": a Txn foi confirmada pelo Store, mas a resposta
                    # é descartada aqui, como se a conexão tivesse caído antes de ela chegar ao nó.
                    self.log.log("STORE_ATTEMPT", outcome="unknown", error="resposta descartada pelo hook "
                                 "(simula perda da resposta após o commit)", dropped_by_hook=True,
                                 **{k: v for k, v in info.items() if k not in ("revision", "raft_term")})
                    res.unknown_attempts += 1
                    self._rotate()
                    continue
                applied_kvs = [] if t.succeeded else t.responses[0].response_range.kvs
                if not t.succeeded and not applied_kvs:
                    # contador mudou entre a leitura e a Txn (escrita atrasada/concorrente): relê e tenta de novo
                    cur = t.responses[1].response_range.kvs
                    self.log.log("STORE_ATTEMPT", outcome="cas_conflict",
                                 counter_now=int(cur[0].value) if cur else 0,
                                 counter_mod_rev_now=cur[0].mod_revision if cur else 0, **info)
                else:
                    if t.succeeded:
                        res.status, res.seq, res.counter = "APPLIED", n + 1, n + 1
                        res.revision = hdr.revision
                    else:
                        prev = json.loads(applied_kvs[0].value)
                        res.status, res.seq = "DUPLICATE", prev.get("seq")
                        res.revision = applied_kvs[0].mod_revision
                        info.update(applied_rev=applied_kvs[0].mod_revision, previous=prev)
                    res.raft_term, res.member_id, res.endpoint = hdr.raft_term, f"{hdr.member_id:x}", ep.name
                    self.log.log("STORE_ATTEMPT", outcome=res.status.lower(), seq=res.seq, **info)
                    break
            except grpc.RpcError as exc:
                outcome = classify_error(exc, phase)
                if outcome == "unknown":
                    res.unknown_attempts += 1
                self.log.log("STORE_ATTEMPT", outcome=outcome, phase=phase, code=exc.code().name,
                             error=(exc.details() or "")[:160], latency_s=round(time.monotonic() - ta, 6),
                             **info)
                self._rotate()
            if time.monotonic() - t0 > self.deadline:
                break  # desiste: o resultado fica desconhecido para quem pediu (o cliente reenvia o mesmo rid)
            time.sleep(backoff)
            backoff = min(backoff * 2, 1.0)
        res.total_s = round(time.monotonic() - t0, 6)
        return res

    def _rotate(self):
        self.cur = (self.cur + 1) % len(self.eps)

    def _steer(self, directive: dict) -> bool:
        name = (directive or {}).get("use_endpoint")
        for i, ep in enumerate(self.eps):
            if ep.name == name and i != self.cur:
                self.cur = i
                return True
        return False


# ---------------------------------------------------------------------------------------------------
# Inspeção das réplicas (usada pelo orquestrador, pelo verificador e pelo show_store.py)
# ---------------------------------------------------------------------------------------------------
def member_status(ep: Endpoint, timeout: float = 1.0) -> dict:
    c = ep.get()
    s = c.maintenancestub.Status(etcdrpc.StatusRequest(), timeout)
    return {"name": ep.name, "member_id": f"{s.header.member_id:x}", "leader": f"{s.leader:x}",
            "raft_index": s.raftIndex, "raft_term": s.raftTerm, "revision": s.header.revision,
            "version": s.version, "db_size": s.dbSize}


def member_names(eps: list[Endpoint], timeout: float = 1.0) -> dict:
    """member_id (hex) -> nome do membro, pelo MemberList de qualquer membro vivo."""
    for ep in eps:
        try:
            resp = ep.get().clusterstub.MemberList(etcdrpc.MemberListRequest(), timeout)
            return {f"{m.ID:x}": m.name for m in resp.members}
        except grpc.RpcError:
            continue
    return {}


def read_state(ep: Endpoint, serializable: bool, timeout: float = 3.0) -> dict:
    """Estado de R visto por um membro. serializable=True lê só a cópia local (pode estar atrasada)."""
    req = etcdrpc.RangeRequest(key=_b(STORE_ROOT + "/"), range_end=_prefix_end(STORE_ROOT + "/"),
                               serializable=serializable)
    r = ep.get().kvstub.Range(req, timeout)
    counter, applied, log = 0, {}, {}
    digest = hashlib.sha256()
    for kv in r.kvs:
        k, v = kv.key.decode(), kv.value.decode()
        digest.update(kv.key + b"=" + kv.value + b"\n")
        if k == COUNTER:
            counter = int(v)
        elif k.startswith(APPLIED):
            applied[k[len(APPLIED):]] = {**json.loads(v), "mod_revision": kv.mod_revision}
        elif k.startswith(LOG):
            log[int(k[len(LOG):])] = {**json.loads(v), "mod_revision": kv.mod_revision}
    return {"endpoint": ep.name, "serializable": serializable, "member_id": f"{r.header.member_id:x}",
            "revision": r.header.revision, "raft_term": r.header.raft_term, "counter": counter,
            "applied": applied, "log": {str(k): log[k] for k in sorted(log)}, "keys": len(r.kvs),
            "digest": digest.hexdigest()[:16]}


def hash_kv(ep: Endpoint, revision: int, timeout: float = 3.0) -> dict:
    """HashKV: hash do armazenamento MVCC do membro até a revisão dada (igual em réplicas convergentes)."""
    r = ep.get().maintenancestub.HashKV(etcdrpc.HashKVRequest(revision=revision), timeout)
    return {"endpoint": ep.name, "member_id": f"{r.header.member_id:x}", "revision": revision,
            "hash": r.hash, "compact_revision": r.compact_revision}
