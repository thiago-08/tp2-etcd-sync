"""Cliente: faz de 10 a 50 pedidos de escrita em R ao seu nó do Cluster Sync.

Conhece APENAS um nó (NODE_URL). Cada pedido tem request_id único (<client>-<n>).
Entre pedidos espera um tempo aleatório (THINK_MIN..THINK_MAX, padrão 1 a 5 s).
"""
import random
import time

from .config import env_float, env_int, env_str
from .http_util import post_json, wait_http
from .logutil import JsonlLogger


def main():
    client_id = env_str("CLIENT_ID", "c1")
    node_url = env_str("NODE_URL", "http://localhost:9000")
    seed = env_str("SEED", "1")
    start_at = env_float("START_AT", 0.0)

    requests_n = env_int("REQUESTS", 10)
    think_min, think_max = env_float("THINK_MIN", 1.0), env_float("THINK_MAX", 5.0)
    heavy = env_str("HEAVY_CLIENT", "") == client_id  # cenário de carga desigual
    if heavy:
        requests_n = env_int("HEAVY_REQUESTS", requests_n)
        think_min = env_float("HEAVY_THINK_MIN", think_min)
        think_max = env_float("HEAVY_THINK_MAX", think_max)

    log = JsonlLogger(client_id)
    rng = random.Random(f"{seed}:{client_id}")
    log.log("CLIENT_START", node_url=node_url, planned=requests_n, think_min=think_min,
            think_max=think_max, heavy=heavy, seed=seed)

    wait_http(f"{node_url}/health")
    delay = start_at - time.time()  # largada conjunta (START_AT é só um gatilho de partida)
    if delay > 0:
        time.sleep(delay)

    max_sends = env_int("MAX_SENDS", 20)       # TP3: reenvios do MESMO request_id até obter COMMITTED
    resend_wait = env_float("RESEND_WAIT", 1.0)
    t_start = time.monotonic()
    completed = gave_up = 0
    for seq in range(1, requests_n + 1):
        request_id = f"{client_id}-{seq}"
        t_first = time.monotonic()
        for send in range(1, max_sends + 1):
            t0 = time.monotonic()
            log.log("SEND", request_id=request_id, send=send)
            try:
                resp = post_json(f"{node_url}/request", {"client_id": client_id, "request_id": request_id},
                                 timeout=3600, retries=1)
            except Exception as exc:  # noqa: BLE001  (nó inalcançável / erro: resultado desconhecido)
                resp = {"status": "ERROR", "error": str(exc)[:160]}
            if resp.get("status") == "COMMITTED":
                log.log("RECEIVED_COMMITTED", request_id=request_id, send=send,
                        latency_s=round(time.monotonic() - t0, 6),
                        total_latency_s=round(time.monotonic() - t_first, 6),
                        node_wait_s=resp.get("wait_s"), store_status=resp.get("store_status"),
                        seq=resp.get("seq"), revision=resp.get("revision"), raft_term=resp.get("raft_term"),
                        member=resp.get("member"))
                completed += 1
                break
            # UNKNOWN/ERROR: não sabemos se R foi alterado. Reenviar o mesmo request_id é seguro: a
            # deduplicação no Store garante no máximo um incremento por pedido.
            log.log("RECEIVED_" + resp.get("status", "ERROR"), request_id=request_id, send=send,
                    latency_s=round(time.monotonic() - t0, 6), error=resp.get("error"))
            time.sleep(resend_wait)
        else:
            gave_up += 1
            log.log("GAVE_UP", request_id=request_id, sends=max_sends)
        if seq < requests_n:
            time.sleep(rng.uniform(think_min, think_max))

    log.log("CLIENT_DONE", completed=completed, gave_up=gave_up, total_s=round(time.monotonic() - t_start, 6))
    log.close()


if __name__ == "__main__":
    main()
