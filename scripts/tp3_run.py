#!/usr/bin/env python3
"""TP3 — orquestra UMA execução: Cluster Store (3 membros) + Cluster Sync + clientes, injeta a falha do
cenário (família F2, elemento do Cluster Store), reintegra o membro, espera as réplicas convergirem, tira o
retrato final de R em cada réplica e roda o verificador.

Exemplos
  python scripts/tp3_run.py --scenario base
  python scripts/tp3_run.py --scenario m2-leader --seed 2
  python scripts/tp3_run.py --scenario quorum-loss

Cenários (momentos da família F2; "líder" = líder Raft do etcd no instante da falha)
  base         sem falha (referência)
  m1-leader    momento 1: sem operação em andamento, cai o LÍDER
  m1-follower  momento 1: sem operação em andamento, cai um SEGUIDOR
  m2-leader    momento 2: pedido recebido por um seguidor e encaminhado ao líder; o líder é isolado dos
               pares (omissão) antes de confirmar e depois cai
  m2-follower  momento 2: pedido recebido por um seguidor isolado dos pares (não consegue encaminhá-lo);
               o seguidor cai antes de confirmar
  m3-leader    momento 3: o líder grava a entrada no próprio log mas a propagação às réplicas é interrompida
               (isolado dos pares); depois cai. A entrada nunca é confirmada
  m3-follower  momento 3: um seguidor é isolado durante a propagação; o líder confirma com a outra réplica
               (2 de 3) e o seguidor cai
  m3-ack-lost  momento 3 (resposta perdida): a escrita é confirmada pela maioria, mas o líder cai e a
               resposta não chega ao nó (hook descarta a resposta)
  quorum-loss  extensão: caem 2 membros (líder + seguidor): sem quórum, escritas e leituras linearizáveis
               bloqueiam até a reintegração

Hooks: os nós chamam o controlador (este processo, porta --hook-port) em before_op / before_txn / after_txn
de cada escrita em R. O controlador provoca a falha no pedido de número --fault-at (contagem de before_op).
"""
import argparse
import datetime
import json
import os
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

import tp3_compose  # noqa: E402
import tp3_verify  # noqa: E402
from clustersync.http_util import get_json, post_json, wait_http  # noqa: E402
from clustersync.logutil import JsonlLogger  # noqa: E402
from clustersync.store import (hash_kv, member_names, member_status, parse_endpoints,  # noqa: E402
                               read_state)

COMPOSE_FILE = ROOT / "docker-compose.tp3.generated.yml"
PEERNET = "tp3_peernet"
SCENARIOS = {
    "base":        None,
    "m1-leader":   {"moment": 1, "phase": "before_op",  "target": "leader",   "action": "crash"},
    "m1-follower": {"moment": 1, "phase": "before_op",  "target": "follower", "action": "crash"},
    "m2-leader":   {"moment": 2, "phase": "before_txn", "target": "leader",   "action": "isolate_crash",
                    "send_to": "other"},
    "m2-follower": {"moment": 2, "phase": "before_txn", "target": "follower", "action": "isolate_crash",
                    "send_to": "target"},
    "m3-leader":   {"moment": 3, "phase": "before_txn", "target": "leader",   "action": "isolate_crash",
                    "send_to": "target"},
    "m3-follower": {"moment": 3, "phase": "before_txn", "target": "follower", "action": "isolate_crash",
                    "send_to": "leader"},
    "m3-ack-lost": {"moment": 3, "phase": "after_txn",  "target": "leader",   "action": "crash",
                    "send_to": "target", "drop_response": True},
    "quorum-loss": {"moment": 1, "phase": "before_op",  "target": "leader+follower", "action": "crash"},
}


def sh(*args, check=True, quiet=True):
    return subprocess.run(list(args), check=check, text=True,
                          stdout=subprocess.PIPE if quiet else None, stderr=subprocess.STDOUT if quiet else None)


class FaultController:
    """Recebe os hooks dos nós, provoca a falha no instante escolhido e registra a linha do tempo
    (controller.jsonl + eventos no observador, no mesmo relógio dos BEGIN/END)."""

    def __init__(self, a, log_dir: Path, eps, observer_url: str):
        self.a, self.eps, self.observer_url = a, eps, observer_url
        self.spec = SCENARIOS[a.scenario]
        self.log = JsonlLogger("controller", log_dir=str(log_dir))
        self.mu = threading.Lock()
        self.count = 0
        self.fault_rid = None
        self.fired = False
        self.targets: list[str] = []
        self.down: set[str] = set()
        self.isolated: set[str] = set()
        self.old_leader = None
        self.t_fault = None
        self.timers: list[threading.Thread] = []
        self.done_reintegration = threading.Event()
        if self.spec is None:
            self.done_reintegration.set()
        self.names = member_names(eps)

    # ------------------------------------------------------------------ registro
    def event(self, name, **fields):
        rec = self.log.log(name, **fields)
        try:
            post_json(f"{self.observer_url}/event", {"name": name, "scenario": self.a.scenario, **fields},
                      timeout=5, retries=2)
        except Exception:  # noqa: BLE001
            pass
        return rec

    def statuses(self) -> list[dict]:
        out = []
        for ep in self.eps:
            try:
                s = member_status(ep)
                s["leader_name"] = self.names.get(s["leader"], None if s["leader"] == "0" else s["leader"])
                out.append(s)
            except Exception as exc:  # noqa: BLE001
                out.append({"name": ep.name, "error": str(exc)[:80]})
        return out

    def leader(self, exclude=()) -> str | None:
        for s in self.statuses():
            if "error" not in s and s["name"] not in exclude and s.get("leader_name") \
                    and s["leader_name"] not in exclude:
                return s["leader_name"]
        return None

    # ------------------------------------------------------------- ações docker
    def crash(self, m):
        sh("docker", "kill", f"tp3-{m}")
        self.down.add(m)

    def isolate(self, m):
        sh("docker", "network", "disconnect", PEERNET, f"tp3-{m}")
        self.isolated.add(m)

    def reintegrate(self, m):
        if m in self.isolated:
            sh("docker", "network", "connect", "--alias", f"{m}-peer", PEERNET, f"tp3-{m}")
            self.isolated.discard(m)
        if m in self.down:
            sh("docker", "start", f"tp3-{m}")
            self.down.discard(m)

    # ------------------------------------------------------------------- hooks
    def hook(self, d: dict) -> dict:
        phase, rid = d.get("phase"), d.get("request_id")
        if self.spec is None:
            return {}
        with self.mu:
            if phase == "before_op":
                self.count += 1
                if self.count == self.a.fault_at and self.fault_rid is None:
                    self.fault_rid = rid
                    self.event("FAULT_REQUEST", request_id=rid, node=d.get("node"), write_no=self.count,
                               moment=self.spec["moment"], phase=self.spec["phase"])
            if rid != self.fault_rid or self.fired:
                return {}
            if phase == "before_txn" and self.spec["phase"] == "after_txn":
                # resposta perdida: primeiro direciona a escrita ao líder; a falha vem no after_txn
                self.old_leader = self.leader()
                self.event("STEER", request_id=rid, use_endpoint=self.old_leader)
                return {"use_endpoint": self.old_leader}
            if phase != self.spec["phase"]:
                return {}
            self.fired = True
            return self._fire(d)

    def _fire(self, d: dict) -> dict:
        spec, a = self.spec, self.a
        before = self.statuses()
        leader = self.old_leader or self.leader()
        self.old_leader = leader
        followers = [ep.name for ep in self.eps if ep.name != leader]
        if spec["target"] == "leader":
            self.targets = [leader]
        elif spec["target"] == "follower":
            # o seguidor contatado pelo nó, se ele for seguidor; senão o primeiro seguidor
            self.targets = [d.get("endpoint") if d.get("endpoint") in followers else followers[0]]
        else:  # leader+follower
            self.targets = [leader, followers[0]]
        self.event("STATE_BEFORE", members=before, leader=leader)
        directive = {}
        if spec.get("send_to") == "target":
            directive["use_endpoint"] = self.targets[0]
        elif spec.get("send_to") == "leader":
            directive["use_endpoint"] = leader
        elif spec.get("send_to") == "other":
            directive["use_endpoint"] = d.get("endpoint") if d.get("endpoint") in followers else followers[0]
        self.t_fault = time.monotonic()
        if spec["action"] == "crash":
            for m in self.targets:
                self.crash(m)
            self.event("CRASH", members=self.targets, was_leader=[m == leader for m in self.targets],
                       request_id=d.get("request_id"), phase=d.get("phase"))
            if spec.get("drop_response"):
                directive["drop_response"] = True
        else:  # isolate_crash: omissão (isolado dos pares) e, após hold_s, queda do processo
            for m in self.targets:
                self.isolate(m)
            self.event("ISOLATE", members=self.targets, was_leader=[m == leader for m in self.targets],
                       request_id=d.get("request_id"), phase=d.get("phase"), send_to=directive.get("use_endpoint"))
            self._later(a.hold_s, self._crash_isolated)
        downtime = a.quorum_downtime if a.scenario == "quorum-loss" else a.downtime
        self._later(0, self._watch_election, leader)
        if a.scenario == "quorum-loss":
            self._later(2.0, self._quorum_probe)
        self._later(downtime + (a.hold_s if spec["action"] == "isolate_crash" else 0), self._reintegrate)
        self.event("DIRECTIVE", request_id=d.get("request_id"), directive=directive)
        return directive

    def _later(self, delay, fn, *args):
        def run():
            time.sleep(delay)
            try:
                fn(*args)
            except Exception as exc:  # noqa: BLE001
                self.event("CONTROLLER_ERROR", error=str(exc)[:200], step=fn.__name__)
        t = threading.Thread(target=run, daemon=True)
        t.start()
        self.timers.append(t)

    def _crash_isolated(self):
        for m in list(self.targets):
            self.crash(m)
        self.event("CRASH", members=self.targets, was_leader=[m == self.old_leader for m in self.targets],
                   after_isolation_s=self.a.hold_s)

    def _watch_election(self, old_leader):
        """Mede quanto tempo o Store fica sem líder (ou com o líder antigo inalcançável)."""
        t0 = time.monotonic()
        lost = old_leader in self.targets
        while time.monotonic() - t0 < 60:
            live = [s for s in self.statuses() if "error" not in s and s["name"] not in self.targets]
            leaders = {s.get("leader_name") for s in live}
            if lost:
                if len(leaders) == 1 and None not in leaders and old_leader not in leaders:
                    new = leaders.pop()
                    self.event("LEADER_ELECTED", leader=new, old_leader=old_leader,
                               election_s=round(time.monotonic() - t0, 3),
                               raft_term=max(s["raft_term"] for s in live), members=self.statuses())
                    return
                if len(live) < 2 and time.monotonic() - t0 > 3:
                    self.event("NO_QUORUM", live=[s["name"] for s in live], members=self.statuses())
                    return
            else:
                self.event("LEADER_KEPT", leader=old_leader, members=self.statuses())
                return
            time.sleep(0.1)

    def _quorum_probe(self):
        """Sem quórum: leitura serializável no sobrevivente responde (cópia local), a linearizável não."""
        alive = [ep for ep in self.eps if ep.name not in self.targets]
        for ep in alive:
            res = {"endpoint": ep.name}
            try:
                s = read_state(ep, serializable=True, timeout=2)
                res["serializable"] = {"ok": True, "counter": s["counter"], "revision": s["revision"]}
            except Exception as exc:  # noqa: BLE001
                res["serializable"] = {"ok": False, "error": str(exc)[:80]}
            try:
                s = read_state(ep, serializable=False, timeout=2)
                res["linearizable"] = {"ok": True, "counter": s["counter"]}
            except Exception as exc:  # noqa: BLE001
                res["linearizable"] = {"ok": False, "error": getattr(exc, "details", lambda: str(exc))()[:80]}
            self.event("QUORUM_PROBE", **res)

    def _reintegrate(self):
        members = list(self.targets)
        for m in members:
            self.reintegrate(m)
        t0 = time.monotonic()
        self.event("REINTEGRATE", members=members)
        # espera o membro reintegrado alcançar o líder (mesmo raft_index / revisão)
        while time.monotonic() - t0 < 60:
            st = [s for s in self.statuses() if "error" not in s]
            if len(st) == len(self.eps) and len({s["leader"] for s in st}) == 1 and st[0]["leader"] != "0" \
                    and len({s["revision"] for s in st}) == 1:
                self.event("CAUGHT_UP", members=members, catch_up_s=round(time.monotonic() - t0, 3),
                           states=st)
                break
            time.sleep(0.2)
        else:
            self.event("CATCH_UP_TIMEOUT", members=members, states=self.statuses())
        self.done_reintegration.set()

    def finish(self):
        """Garante a reintegração (se o cenário terminou antes do timer) antes do retrato final."""
        if self.spec is not None and not self.fired:
            self.event("FAULT_NOT_FIRED", writes=self.count, fault_at=self.a.fault_at)
            self.done_reintegration.set()
        self.done_reintegration.wait(timeout=120)
        self.log.close()


def serve_hooks(ctrl: FaultController, port: int) -> ThreadingHTTPServer:
    class H(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}")
            try:
                out = ctrl.hook(body)
            except Exception as exc:  # noqa: BLE001
                ctrl.event("CONTROLLER_ERROR", error=str(exc)[:200], hook=body)
                out = {}
            data = json.dumps(out).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    srv = ThreadingHTTPServer(("0.0.0.0", port), H)
    srv.daemon_threads = True
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv


def wait_converged(eps, timeout=60) -> list[dict]:
    t0, last = time.monotonic(), None
    while time.monotonic() - t0 < timeout:
        try:
            st = [member_status(ep) for ep in eps]
            key = [(s["revision"], s["raft_index"], s["leader"]) for s in st]
            if len({k[0] for k in key}) == 1 and len({k[2] for k in key}) == 1 and key[0][2] != "0":
                if last == key:
                    return st
                last = key
        except Exception:  # noqa: BLE001
            last = None
        time.sleep(0.5)
    return []


def snapshot(eps, log_dir: Path):
    """Retrato final de R: leitura linearizável (estado confirmado) + leitura serializável e HashKV em cada
    réplica (o que cada cópia guarda localmente), para conferir convergência."""
    out = {"members": member_names(eps), "status": [], "linearizable": None, "replicas": [], "hashkv": []}
    for ep in eps:
        try:
            out["status"].append(member_status(ep))
        except Exception as exc:  # noqa: BLE001
            out["status"].append({"name": ep.name, "error": str(exc)[:120]})
    for ep in eps:
        try:
            out["linearizable"] = read_state(ep, serializable=False)
            break
        except Exception:  # noqa: BLE001
            continue
    for ep in eps:
        try:
            out["replicas"].append(read_state(ep, serializable=True))
        except Exception as exc:  # noqa: BLE001
            out["replicas"].append({"endpoint": ep.name, "error": str(exc)[:120]})
    revs = [r["revision"] for r in out["replicas"] if "revision" in r]
    if revs:
        for ep in eps:
            try:
                out["hashkv"].append(hash_kv(ep, min(revs)))
            except Exception as exc:  # noqa: BLE001
                out["hashkv"].append({"endpoint": ep.name, "error": str(exc)[:120]})
    (log_dir / "store_final.json").write_text(json.dumps(out, indent=1, ensure_ascii=False), encoding="utf-8")
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--scenario", choices=list(SCENARIOS), default="base")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--nodes", type=int, default=5)
    ap.add_argument("--clients", type=int, default=5)
    ap.add_argument("--requests", type=int, default=10, help="pedidos por cliente (enunciado: 10 a 50)")
    ap.add_argument("--think-min", type=float, default=1.0)
    ap.add_argument("--think-max", type=float, default=5.0)
    ap.add_argument("--fault-at", type=int, default=12, help="a falha ocorre na N-ésima escrita em R")
    ap.add_argument("--hold-s", type=float, default=1.5, help="isolamento -> queda (momentos 2 e 3)")
    ap.add_argument("--downtime", type=float, default=8.0, help="queda -> reintegração do membro")
    ap.add_argument("--quorum-downtime", type=float, default=25.0, help="queda -> reintegração (quorum-loss)")
    ap.add_argument("--attempt-timeout", type=float, default=3.0, help="timeout de cada tentativa ao Store")
    ap.add_argument("--store-deadline", type=float, default=20.0, help="nó desiste e responde UNKNOWN")
    ap.add_argument("--hook-port", type=int, default=17000)
    ap.add_argument("--start-delay", type=float, default=5.0)
    ap.add_argument("--run-id", default=None)
    ap.add_argument("--keep", action="store_true", help="não derruba os contêineres no fim")
    ap.add_argument("--no-build", action="store_true", help="usa a imagem tp2-etcd-sync:latest já construída")
    a = ap.parse_args()

    stamp = datetime.datetime.now().strftime("%Y%m%d-%H%M%S")
    run_id = a.run_id or f"tp3-{stamp}-{a.scenario}-s{a.seed}"
    log_dir = ROOT / "logs" / run_id
    log_dir.mkdir(parents=True, exist_ok=True)
    COMPOSE_FILE.write_text(tp3_compose.generate(a.nodes, a.clients), encoding="utf-8")
    dc = ["docker", "compose", "-f", str(COMPOSE_FILE)]
    env = os.environ.copy()
    env.update({"LOCAL_UID": str(os.getuid()), "LOCAL_GID": str(os.getgid()), "RUN_ID": run_id,
                "SEED": str(a.seed), "REQUESTS": str(a.requests), "THINK_MIN": str(a.think_min),
                "THINK_MAX": str(a.think_max), "STORE_ATTEMPT_TIMEOUT": str(a.attempt_timeout),
                "STORE_DEADLINE": str(a.store_deadline),
                "FAULT_HOOK_URL": f"http://host.docker.internal:{a.hook_port}"})
    (log_dir / "run_config.json").write_text(json.dumps({**vars(a), "run_id": run_id,
                                                         "spec": SCENARIOS[a.scenario]}, indent=1))
    print(f"Execução {run_id}: cenário {a.scenario}, semente {a.seed}", flush=True)
    eps = parse_endpoints("store1=localhost:23791,store2=localhost:23792,store3=localhost:23793")
    obs_url = "http://localhost:18080"
    srv = None
    try:
        subprocess.run(dc + ["down", "-v", "-t", "2"], cwd=ROOT, env=env, capture_output=True)
        if not a.no_build:
            subprocess.run(dc + ["build", "-q"], check=True, cwd=ROOT, env=env)
        subprocess.run(dc + ["up", "-d", "etcd-sync", "store1", "store2", "store3", "observer"], check=True,
                       cwd=ROOT, env=env, capture_output=True)
        wait_http(f"{obs_url}/health", 60)
        if not wait_converged(eps, 60):
            sys.exit("Cluster Store não formou quórum")
        ctrl = FaultController(a, log_dir, eps, obs_url)
        srv = serve_hooks(ctrl, a.hook_port)
        ctrl.event("RUN_START", scenario=a.scenario, seed=a.seed, members=ctrl.statuses())
        env["START_AT"] = f"{time.time() + a.start_delay:.3f}"
        nodes = [f"node{i}" for i in range(1, a.nodes + 1)]
        clients = [f"client{j}" for j in range(1, a.clients + 1)]
        subprocess.run(dc + ["up", "-d", *nodes, *clients], check=True, cwd=ROOT, env=env, capture_output=True)
        ids = sh(*dc, "ps", "-aq", *clients).stdout.split()
        total = a.clients * a.requests
        waiter = subprocess.Popen(["docker", "wait", *ids], stdout=subprocess.DEVNULL)
        last = 0.0
        while waiter.poll() is None:
            time.sleep(0.5)
            if time.monotonic() - last > 10:
                last = time.monotonic()
                try:
                    s = get_json(f"{obs_url}/stats")
                    print(f"  ... escritas em R concluídas: {s['ends']}/{total}", flush=True)
                except Exception:  # noqa: BLE001
                    pass
        ctrl.finish()
        st = wait_converged(eps, 60)
        ctrl.event("CONVERGED" if st else "NOT_CONVERGED", members=st)
        snapshot(eps, log_dir)
    finally:
        if srv:
            srv.shutdown()
        if not a.keep:
            subprocess.run(dc + ["down", "-v", "-t", "5"], cwd=ROOT, env=env, capture_output=True)
    sys.exit(tp3_verify.run(log_dir))


if __name__ == "__main__":
    main()
