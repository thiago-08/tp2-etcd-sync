"""Elemento do Cluster Sync.

Recebe pedidos de UM ou mais clientes (HTTP), obtém a autorização via
acquire(R, request_id), executa a seção crítica simulada (sleep aleatório,
com BEGIN/END registrados no observador), libera via release(R, request_id)
e responde COMMITTED. A sincronização (mutex.py) fica separada da seção
crítica (CriticalSection abaixo).

TP3 (STORE_ENDPOINTS definido): a seção crítica passa a ser a escrita real em R no
Cluster Store (StoreSection -> store.StoreClient: Txn condicional com deduplicação
por request_id). O nó só responde COMMITTED depois que o Store confirmou a escrita
(maioria Raft); se não obtiver confirmação dentro de STORE_DEADLINE responde
UNKNOWN e o cliente reenvia o mesmo request_id. FAULT_HOOK_URL liga os hooks
before_op / before_txn / after_txn usados pelos experimentos de falha (tp3_run.py).

SYNC_MODE: etcd (receita do mutex no cliente), etcd-api (API de concorrência do
etcd: Lock/Unlock) ou none (proteção desligada, só para validar o observador).

Extensão (SEMAPHORE_K > 0): antes de escrever em R o pedido passa por uma etapa
separada de capacidade limitada, protegida por um semáforo distribuído com K
permissões (semaphore.py):
  REQUEST → [SEM_ACQUIRE → SEM_ENTER → SEM_EXIT → SEM_RELEASE] → ACQUIRE → ENTER → EXIT → RELEASE → COMMITTED
"""
import json
import random
import signal
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from .config import env_float, env_int, env_str
from .http_util import post_json, wait_http
from .logutil import JsonlLogger
from .mutex import make_lock_service
from .semaphore import make_semaphore_service
from .store import StoreClient, parse_endpoints


class CriticalSection:
    """Etapa simulada (sleep aleatório) com BEGIN/END no observador. Serve para a
    seção crítica de R (limite 1; eventos ENTER/EXIT) e para a etapa do semáforo
    (limite K; eventos SEM_ENTER/SEM_EXIT). Não conhece o mecanismo de lock."""

    def __init__(self, observer_url: str, d_min: float, d_max: float, rng, node_id: str, log,
                 resource: str = "R", limit: int = 1, prefix: str = ""):
        self.observer_url = observer_url
        self.d_min, self.d_max = d_min, d_max
        self.rng = rng
        self._rng_lock = threading.Lock()
        self.node_id = node_id
        self.log = log
        self.resource, self.limit, self.prefix = resource, limit, prefix

    def run(self, client_id: str, request_id: str) -> float:
        meta = {"node": self.node_id, "client": client_id, "request_id": request_id}
        obs = {**meta, "resource": self.resource, "limit": self.limit}
        # BEGIN é registrado ANTES do sleep (a aplicação espera a confirmação)
        post_json(f"{self.observer_url}/begin", obs)
        self.log.log(f"{self.prefix}ENTER", **meta)
        with self._rng_lock:
            duration = self.rng.uniform(self.d_min, self.d_max)
        time.sleep(duration)
        # END é registrado DEPOIS do sleep e antes do release
        post_json(f"{self.observer_url}/end", obs)
        self.log.log(f"{self.prefix}EXIT", cs_s=round(duration, 6), **meta)
        return duration


class FaultHook:
    """Hooks dos experimentos de falha (TP3, família F2). Desligado se FAULT_HOOK_URL estiver vazio.
    Em pontos fixos da escrita em R o nó avisa o controlador de falhas e espera a resposta; o controlador
    pode provocar a falha nesse instante e devolver diretivas (endpoint a usar, descartar a resposta).
    Pontos: before_op (antes de tocar no Store), before_txn (leitura feita, Txn ainda não enviada),
    after_txn (Txn confirmada pelo Store, resposta ainda não usada pelo nó)."""

    def __init__(self, url: str, node_id: str, log):
        self.url, self.node_id, self.log = url, node_id, log

    def __call__(self, phase: str, **info) -> dict:
        if not self.url:
            return {}
        try:
            d = post_json(f"{self.url}/hook", {"phase": phase, "node": self.node_id, **info},
                          timeout=120, retries=2)
        except Exception as exc:  # noqa: BLE001  (sem controlador: segue normalmente)
            self.log.log("HOOK_ERROR", phase=phase, error=str(exc)[:120])
            return {}
        if d:
            self.log.log("HOOK", phase=phase, directive=d, **info)
        return d


class StoreSection:
    """Seção crítica do TP3: operação REAL em R no Cluster Store (substitui o sleep do TP2).
    BEGIN/END continuam indo ao observador (exclusão mútua sobre R); o END leva o resultado da escrita."""

    def __init__(self, observer_url: str, store, node_id: str, log, hook=None):
        self.observer_url, self.store, self.node_id, self.log = observer_url, store, node_id, log
        self.hook = hook

    def run(self, client_id: str, request_id: str):
        meta = {"node": self.node_id, "client": client_id, "request_id": request_id}
        obs = {**meta, "resource": "R", "limit": 1}
        post_json(f"{self.observer_url}/begin", obs)
        self.log.log("ENTER", **meta)
        res = self.store.apply_increment(request_id, client_id, hook=self.hook)
        post_json(f"{self.observer_url}/end", {**obs, "outcome": res.status, "seq": res.seq})
        self.log.log("EXIT", **meta)
        self.log.log("STORE_RESULT", status=res.status, seq=res.seq, revision=res.revision,
                     raft_term=res.raft_term, member=res.member_id, endpoint=res.endpoint,
                     attempts=res.attempts, unknown_attempts=res.unknown_attempts,
                     endpoints=res.endpoints, total_s=res.total_s, **meta)
        return res


class ClusterSyncNode:
    def __init__(self, node_id: str, lock, cs: CriticalSection, resource: str, log,
                 sem=None, sem_stage: CriticalSection | None = None, stage_name: str = "S"):
        self.node_id, self.lock, self.cs, self.resource, self.log = node_id, lock, cs, resource, log
        self.sem, self.sem_stage, self.stage_name = sem, sem_stage, stage_name

    def _semaphore_stage(self, client_id: str, request_id: str, meta: dict, trace) -> float:
        """Etapa separada de capacidade K: acquire de permissão → etapa → release."""
        t0 = time.monotonic()
        info = self.sem.acquire(self.stage_name, request_id, trace=trace)
        wait_s = time.monotonic() - t0
        self.log.log("SEM_ACQUIRE", wait_s=round(wait_s, 6), create_rev=info.create_rev,
                     queued_ahead=info.queued_ahead, wakeups=info.wakeups, rounds=info.rounds,
                     timeouts=info.timeouts, etcd_ops=info.etcd_ops, permits=self.sem.permits, **meta)
        try:
            self.sem_stage.run(client_id, request_id)
        finally:
            rel_ops = self.sem.release(self.stage_name, request_id, trace=trace)
            self.log.log("SEM_RELEASE", etcd_ops=rel_ops, **meta)
        return wait_s

    def handle_request(self, client_id: str, request_id: str) -> dict:
        meta = {"node": self.node_id, "client": client_id, "request_id": request_id}
        t_req = time.monotonic()
        self.log.log("REQUEST", **meta)

        def trace(event, **fields):
            self.log.log(event, node=self.node_id, request_id=request_id, **fields)

        sem_wait = None
        if self.sem is not None:
            sem_wait = self._semaphore_stage(client_id, request_id, meta, trace)

        t0 = time.monotonic()  # espera por R medida no próprio processo (relógio monotônico)
        info = self.lock.acquire(self.resource, request_id, trace=trace)
        wait_s = time.monotonic() - t0
        self.log.log("ACQUIRE", wait_s=round(wait_s, 6), create_rev=info.create_rev,
                     queued_ahead=info.queued_ahead, wakeups=info.wakeups, rounds=info.rounds,
                     timeouts=info.timeouts, etcd_ops=info.etcd_ops, inst_ops=info.inst_ops,
                     lock_mode=self.lock.mode, **meta)
        try:
            out = self.cs.run(client_id, request_id)
        finally:
            rel_ops = self.lock.release(self.resource, request_id, trace=trace)
            self.log.log("RELEASE", etcd_ops=rel_ops, **meta)
        if isinstance(out, float):  # TP2: seção crítica simulada
            out = None
        if out is not None and out.status == "UNKNOWN":
            # contrato do TP3: sem confirmação do Store não há COMMITTED. O resultado fica desconhecido
            # (a Txn pode ou não ter sido aplicada); o cliente reenvia o MESMO request_id e a deduplicação decide.
            self.log.log("UNKNOWN", total_s=round(time.monotonic() - t_req, 6),
                         attempts=out.attempts, **meta)
            return {"status": "UNKNOWN", "request_id": request_id, "node": self.node_id,
                    "attempts": out.attempts}
        extra = {} if out is None else {"store_status": out.status, "seq": out.seq, "revision": out.revision,
                                        "raft_term": out.raft_term, "member": out.member_id,
                                        "endpoint": out.endpoint, "store_attempts": out.attempts}
        self.log.log("COMMITTED", total_s=round(time.monotonic() - t_req, 6), **extra, **meta)
        result = {"status": "COMMITTED", "request_id": request_id, "node": self.node_id,
                  "wait_s": round(wait_s, 6), **extra}
        if sem_wait is not None:
            result["sem_wait_s"] = round(sem_wait, 6)
        return result


class Server(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 128


def make_handler(node: ClusterSyncNode):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def _reply(self, code: int, body: dict):
            data = json.dumps(body).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            if self.path == "/health":
                self._reply(200, {"ok": True, "node": node.node_id})
            else:
                self._reply(404, {"error": "not found"})

        def do_POST(self):
            if self.path != "/request":
                return self._reply(404, {"error": "not found"})
            length = int(self.headers.get("Content-Length", 0))
            body = json.loads(self.rfile.read(length) or b"{}")
            try:
                # cada pedido roda na sua thread; pedidos simultâneos do mesmo nó
                # viram chaves distintas na fila do etcd (são enfileirados pelo protocolo)
                result = node.handle_request(body["client_id"], body["request_id"])
                self._reply(200, result)
            except Exception as exc:  # noqa: BLE001
                node.log.log("ERROR", request_id=body.get("request_id"), error=repr(exc)[:200])
                self._reply(500, {"status": "ERROR", "error": str(exc)})

    return Handler


def main():
    node_id = env_str("NODE_ID", "node1")
    port = env_int("NODE_PORT", 9000)
    mode = env_str("SYNC_MODE", "etcd")
    seed = env_str("SEED", "1")
    resource = env_str("RESOURCE", "R")
    cs_min, cs_max = env_float("CS_MIN", 0.2), env_float("CS_MAX", 1.0)
    observer_url = env_str("OBSERVER_URL", "http://localhost:8000")
    run_mode = env_str("RUN_MODE", "manual")  # local | docker | manual (só para o registro)

    log = JsonlLogger(node_id)
    wait_http(f"{observer_url}/health")
    lock = make_lock_service(mode, env_str("ETCD_HOST", "localhost"), env_int("ETCD_PORT", 2379),
                             env_int("SESSION_TTL", 10), node_id, log)
    rng = random.Random(f"{seed}:{node_id}")
    store_spec = env_str("STORE_ENDPOINTS", "")
    if store_spec:  # TP3: a seção crítica é a escrita real em R no Cluster Store
        eps = parse_endpoints(store_spec)
        preferred = (int("".join(ch for ch in node_id if ch.isdigit()) or "1") - 1) % len(eps)
        store = StoreClient(eps, preferred, log, node_id,
                            attempt_timeout=env_float("STORE_ATTEMPT_TIMEOUT", 3.0),
                            deadline=env_float("STORE_DEADLINE", 20.0))
        cs = StoreSection(observer_url, store, node_id, log, FaultHook(env_str("FAULT_HOOK_URL", ""), node_id, log))
        log.log("STORE_CONFIG", endpoints=[e.name for e in eps], preferred=eps[preferred].name,
                attempt_timeout=store.attempt_timeout, deadline=store.deadline)
    else:          # TP2: seção crítica simulada (sleep)
        cs = CriticalSection(observer_url, cs_min, cs_max, rng, node_id, log)

    # extensão: etapa separada com semáforo de K permissões (0 = desligada)
    sem_k = env_int("SEMAPHORE_K", 0)
    stage_name = env_str("STAGE_NAME", "S")
    stage_min, stage_max = env_float("STAGE_MIN", 0.2), env_float("STAGE_MAX", 1.0)
    sem = sem_stage = None
    if sem_k > 0:
        sem = make_semaphore_service(mode, lock, sem_k, node_id, log)
        sem_stage = CriticalSection(observer_url, stage_min, stage_max,
                                    random.Random(f"{seed}:{node_id}:stage"), node_id, log,
                                    resource=stage_name, limit=sem_k, prefix="SEM_")
    node = ClusterSyncNode(node_id, lock, cs, resource, log, sem, sem_stage, stage_name)

    server = Server(("0.0.0.0", port), make_handler(node))
    log.log("NODE_START", port=port, run_mode=run_mode, sync_mode=mode, seed=seed, resource=resource,
            cs_min=cs_min, cs_max=cs_max, semaphore_k=sem_k, stage=stage_name,
            stage_min=stage_min, stage_max=stage_max)

    def stop(*_):
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    try:
        server.serve_forever()
    finally:
        lock.close()
        log.log("NODE_STOP")
        log.close()


if __name__ == "__main__":
    main()
