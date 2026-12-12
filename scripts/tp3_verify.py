#!/usr/bin/env python3
"""Verificador do TP3: confere pedidos x histórico de R x réplicas de uma execução.

Uso:  python scripts/tp3_verify.py logs/<run_id>

Classifica cada pedido pelo estado RECUPERADO de R (leitura linearizável depois da reintegração):
  aplicado_uma_vez | aplicado_mais_de_uma_vez | nao_aplicado | desconhecido (Store ilegível no fim)
e cruza com a confirmação ao cliente (COMMITTED), reenvios e tentativas de resultado desconhecido.

Propriedades (o contrato declarado no README):
  1. Deduplicação      - nenhum pedido aparece mais de uma vez no histórico de R.
  2. Sem perdas        - todo pedido confirmado (COMMITTED ao cliente) consta no estado recuperado.
  3. Progresso         - todos os pedidos planejados foram confirmados depois da recuperação.
  4. R consistente     - contador = nº de entradas do histórico = nº de registros applied; seq contíguos;
                         cada applied/<rid> aponta para a entrada do histórico com o mesmo rid.
  5. COMMITTED coerente- o seq informado ao cliente é a posição do pedido no histórico de R.
  6. Convergência      - as 3 réplicas têm o mesmo conteúdo de R (leitura local), a mesma revisão e o mesmo HashKV.
  7. Exclusão mútua    - o observador nunca viu duas escritas em R ao mesmo tempo (Cluster Sync).
Métricas: tempo sem atender, tempo de recuperação, eleição, reintegração, latência mediana/p95, pedidos
concluídos, reenvios, tentativas desconhecidas, deduplicações, efeitos repetidos e confirmadas perdidas.
"""
import json
import re
import statistics
import sys
from collections import Counter, defaultdict
from pathlib import Path

OK_OUTCOMES = {"APPLIED", "DUPLICATE"}


def load(path: Path) -> list[dict]:
    if not path.exists():
        return []
    out = []
    for line in path.read_text(encoding="utf-8").splitlines():
        try:
            out.append(json.loads(line))
        except json.JSONDecodeError:
            pass
    return out


def pct(values, p):
    if not values:
        return None
    s = sorted(values)
    return round(s[min(len(s) - 1, max(0, int(round(p / 100 * (len(s) - 1)))))], 3)


def med(values):
    return round(statistics.median(values), 3) if values else None


def analyze(logdir: Path) -> dict:
    clients = {p.stem: load(p) for p in sorted(logdir.glob("c*.jsonl")) if re.fullmatch(r"c\d+", p.stem)}
    nodes = {p.stem: load(p) for p in sorted(logdir.glob("node*.jsonl"))}
    obs = load(logdir / "observer.jsonl")
    ctrl = load(logdir / "controller.jsonl")
    final_path = logdir / "store_final.json"
    final = json.loads(final_path.read_text(encoding="utf-8")) if final_path.exists() else {}
    cfg = json.loads((logdir / "run_config.json").read_text()) if (logdir / "run_config.json").exists() else {}
    lin = final.get("linearizable")

    # ------------------------------------------------------------------ pedidos
    planned = set()
    sends, confirmed, client_lat, client_seq = Counter(), set(), {}, {}
    gave_up = set()
    for cid, recs in clients.items():
        for r in recs:
            ev = r["event"]
            if ev == "CLIENT_START":
                planned |= {f"{cid}-{i}" for i in range(1, int(r.get("planned", 0)) + 1)}
            elif ev == "SEND":
                sends[r["request_id"]] += 1
            elif ev == "RECEIVED_COMMITTED":
                confirmed.add(r["request_id"])
                client_lat[r["request_id"]] = r.get("total_latency_s", r.get("latency_s"))
                client_seq[r["request_id"]] = r.get("seq")
            elif ev == "GAVE_UP":
                gave_up.add(r["request_id"])

    attempts = defaultdict(list)
    results = defaultdict(list)
    node_commit = {}
    for recs in nodes.values():
        for r in recs:
            ev, rid = r["event"], r.get("request_id")
            if ev == "STORE_ATTEMPT":
                attempts[rid].append(r)
            elif ev == "STORE_RESULT":
                results[rid].append(r)
            elif ev == "COMMITTED":
                node_commit[rid] = r

    log_entries = (lin or {}).get("log", {})
    applied = (lin or {}).get("applied", {})
    in_log = Counter(e["request_id"] for e in log_entries.values())
    seq_of = {e["request_id"]: int(s) for s, e in log_entries.items()}

    requests = []
    for rid in sorted(planned | set(in_log), key=lambda x: (x.split("-")[0], int(x.split("-")[1]))):
        n = in_log.get(rid, 0)
        if lin is None:
            state = "desconhecido"
        else:
            state = "aplicado_uma_vez" if n == 1 else "aplicado_mais_de_uma_vez" if n > 1 else "nao_aplicado"
        atts = attempts.get(rid, [])
        requests.append({
            "request_id": rid, "estado_em_R": state, "vezes_no_historico": n, "seq": seq_of.get(rid),
            "confirmado": rid in confirmed, "envios_cliente": sends.get(rid, 0),
            "tentativas_store": len(atts),
            "tentativas_desconhecidas": sum(1 for a in atts if a.get("outcome") == "unknown"),
            "deduplicado": any(a.get("outcome") == "duplicate" for a in atts),
            "replicas_contatadas": sorted({a.get("endpoint") for a in atts if a.get("endpoint")}),
            "membros_que_responderam": sorted({a.get("member") for a in atts if a.get("member")}),
            "revisao": (applied.get(rid) or {}).get("mod_revision"),
            "raft_term": next((a.get("raft_term") for a in atts if a.get("outcome") in ("applied", "duplicate")),
                              None),
            "latencia_cliente_s": client_lat.get(rid),
        })
    by_state = Counter(r["estado_em_R"] for r in requests)

    checks = []
    repeated = [r["request_id"] for r in requests if r["vezes_no_historico"] > 1]
    checks.append(("Deduplicação: nenhum pedido aplicado mais de uma vez", not repeated and lin is not None,
                   f"efeitos repetidos = {len(repeated)} {repeated[:5]}"))
    lost = sorted(rid for rid in confirmed if in_log.get(rid, 0) == 0)
    checks.append(("Nenhuma operação confirmada (COMMITTED) ausente do estado recuperado", not lost and lin is not None,
                   f"confirmados = {len(confirmed)}, ausentes de R = {len(lost)} {lost[:5]}"))
    missing = sorted(planned - confirmed)
    checks.append(("Todos os pedidos planejados confirmados após a recuperação", not missing and bool(planned),
                   f"planejados = {len(planned)}, confirmados = {len(confirmed)}, sem confirmação = {missing[:5]}"))

    # R consistente
    if lin is not None:
        seqs = sorted(int(s) for s in log_entries)
        bad_link = [rid for rid, rec in applied.items() if seq_of.get(rid) != rec.get("seq")]
        orphans = [rid for rid in in_log if rid not in applied]
        consistent = (lin["counter"] == len(log_entries) == len(applied) and seqs == list(range(1, len(seqs) + 1))
                      and not bad_link and not orphans)
        checks.append(("R consistente: contador = histórico = registros de deduplicação", consistent,
                       f"contador = {lin['counter']}, histórico = {len(log_entries)}, applied = {len(applied)}, "
                       f"seq contíguos = {seqs == list(range(1, len(seqs) + 1))}, vínculos errados = {len(bad_link)}"))
    else:
        checks.append(("R consistente", False, "sem leitura linearizável do estado final (Store sem quórum?)"))

    wrong_seq = [rid for rid, s in client_seq.items() if s is not None and seq_of.get(rid) != s]
    checks.append(("COMMITTED coerente: seq informado ao cliente = posição do pedido em R", not wrong_seq,
                   f"{len(client_seq)} confirmações conferidas, divergentes = {wrong_seq[:5]}"))

    reps = [r for r in final.get("replicas", []) if "digest" in r]
    hk = [h for h in final.get("hashkv", []) if "hash" in h]
    conv = (len(reps) == 3 and len({r["digest"] for r in reps}) == 1 and len({r["revision"] for r in reps}) == 1
            and len(hk) == 3 and len({h["hash"] for h in hk}) == 1)
    checks.append(("Réplicas convergentes (conteúdo de R, revisão e HashKV iguais nos 3 membros)", conv,
                   "; ".join(f"{r['endpoint']}: contador={r['counter']} rev={r['revision']} digest={r['digest']}"
                             for r in reps) + f" | HashKV = {sorted({h['hash'] for h in hk})}"))

    r_ev = sorted((r for r in obs if r["event"] in ("BEGIN", "END") and r.get("resource", "R") == "R"),
                  key=lambda r: r["seq"])
    active, overl = set(), 0
    for r in r_ev:
        if r["event"] == "BEGIN":
            active.add(r["request_id"])
            overl += len(active) > 1
        else:
            active.discard(r["request_id"])
    checks.append(("Exclusão mútua em R (observador, Cluster Sync)", overl == 0, f"sobreposições = {overl}"))

    unconfirmed_applied = sorted(rid for rid in in_log if rid not in confirmed)
    checks.append(("Aplicados sem confirmação ao cliente", True if not unconfirmed_applied else None,
                   f"{len(unconfirmed_applied)} {unconfirmed_applied[:5]} (permitido pelo contrato: resultado "
                   "desconhecido; o reenvio do mesmo request_id resolveria)"))

    # ------------------------------------------------------------- linha do tempo (relógio do observador)
    events = [r for r in obs if r["event"] == "EVENT"]  # eventos do controlador, no relógio do observador
    timeline = [{"evento": e.get("name"), "t_obs": e["mono"], **{k: e[k] for k in
                 ("members", "leader", "old_leader", "election_s", "catch_up_s", "raft_term", "request_id",
                  "send_to", "endpoint", "serializable", "linearizable") if k in e}} for e in events]
    t_fault = next((e["mono"] for e in events if e.get("name") in ("CRASH", "ISOLATE")), None)
    ok_end = [r["mono"] for r in r_ev if r["event"] == "END" and r.get("outcome") in OK_OUTCOMES]
    gaps = [b - a for a, b in zip(ok_end, ok_end[1:])]
    m_fault = {}
    if t_fault is not None:
        before = [t for t in ok_end if t < t_fault]
        after = [t for t in ok_end if t >= t_fault]
        if after:
            m_fault["recuperacao_app_s"] = round(after[0] - t_fault, 3)
            m_fault["tempo_sem_atender_s"] = round(after[0] - (before[-1] if before else t_fault), 3)
        el = next((e for e in events if e.get("name") == "LEADER_ELECTED"), None)
        m_fault["eleicao_s"] = el.get("election_s") if el else None
        m_fault["novo_lider"] = el.get("leader") if el else None
        m_fault["lider_mantido"] = any(e.get("name") == "LEADER_KEPT" for e in events)
        m_fault["sem_quorum"] = any(e.get("name") == "NO_QUORUM" for e in events)
        cu = next((e for e in events if e.get("name") == "CAUGHT_UP"), None)
        m_fault["reintegracao_alcance_s"] = cu.get("catch_up_s") if cu else None
        rein = next((e["mono"] for e in events if e.get("name") == "REINTEGRATE"), None)
        m_fault["queda_ate_reintegracao_s"] = round(rein - t_fault, 3) if rein else None
        fr = next((e for e in events if e.get("name") == "FAULT_REQUEST"), None)
        m_fault["pedido_da_falha"] = fr.get("request_id") if fr else None
        if fr:
            res = results.get(fr.get("request_id"), [])
            m_fault["latencia_store_pedido_da_falha_s"] = res[0].get("total_s") if res else None
    probes = [e for e in events if e.get("name") == "QUORUM_PROBE"]
    if probes:
        m_fault["sondagem_sem_quorum"] = [{k: p.get(k) for k in ("endpoint", "serializable", "linearizable")}
                                          for p in probes]
    fired = cfg.get("spec") is None or t_fault is not None
    checks.append(("Falha do cenário provocada", True if fired else None,
                   "sem falha (referência)" if cfg.get("spec") is None else
                   ("ok" if t_fault is not None else "a falha NÃO ocorreu (poucos pedidos?)")))

    all_att = [a for v in attempts.values() for a in v]
    store_lat = [r[0]["total_s"] for r in results.values() if r and r[0].get("status") in OK_OUTCOMES]
    lat = [v for v in client_lat.values() if v is not None]
    ends = [r["mono"] for r in r_ev]
    metrics = {
        "cenario": cfg.get("scenario"), "semente": cfg.get("seed"),
        "pedidos_planejados": len(planned), "pedidos_concluidos": len(confirmed),
        "estado_em_R": dict(by_state),
        "efeitos_repetidos": len(repeated), "confirmadas_perdidas": len(lost),
        "reenvios_cliente": sum(max(0, c - 1) for c in sends.values()),
        "respostas_unknown_ao_cliente": sum(1 for recs in clients.values() for r in recs
                                            if r["event"] in ("RECEIVED_UNKNOWN", "RECEIVED_ERROR")),
        "tentativas_store": len(all_att),
        "tentativas_extra_store": sum(max(0, len(v) - 1) for v in attempts.values()),
        "tentativas_resultado_desconhecido": sum(1 for a in all_att if a.get("outcome") == "unknown"),
        "tentativas_nao_enviadas": sum(1 for a in all_att if a.get("outcome") == "not_sent"),
        "deduplicacoes": sum(1 for a in all_att if a.get("outcome") == "duplicate"),
        "conflitos_cas": sum(1 for a in all_att if a.get("outcome") == "cas_conflict"),
        "latencia_cliente_mediana_s": med(lat), "latencia_cliente_p95_s": pct(lat, 95),
        "latencia_cliente_max_s": round(max(lat), 3) if lat else None,
        "latencia_store_mediana_s": med(store_lat), "latencia_store_p95_s": pct(store_lat, 95),
        "tempo_total_s": round(ends[-1] - ends[0], 3) if ends else 0,
        "maior_intervalo_entre_commits_s": round(max(gaps), 3) if gaps else None,
        "falha": m_fault,
        "replicas": [{k: r.get(k) for k in ("endpoint", "counter", "revision", "raft_term", "digest", "member_id")}
                     for r in final.get("replicas", [])],
        "status_final": final.get("status"),
        "contador_final": (lin or {}).get("counter"),
    }
    return {"checks": checks, "metrics": metrics, "requests": requests, "timeline": timeline}


def report(res: dict) -> int:
    print("\n=== Verificação (TP3) ===")
    ok_all = True
    for name, ok, detail in res["checks"]:
        ok_all &= ok is not False
        print(f"  [{'AVISO' if ok is None else 'OK' if ok else 'FALHOU'}] {name}: {detail}")
    m = res["metrics"]
    print("\n=== Métricas ===")
    for k, v in m.items():
        if k not in ("falha", "replicas", "status_final"):
            print(f"  {k:<36} {v}")
    if m["falha"]:
        print("\n=== Falha e recuperação (relógio do observador) ===")
        for k, v in m["falha"].items():
            print(f"  {k:<36} {v}")
    affected = [r for r in res["requests"] if r["tentativas_store"] > 1 or r["envios_cliente"] > 1]
    if affected:
        print("\n=== Pedidos afetados pela falha ===")
        for r in affected:
            print(f"  {r['request_id']:<7} {r['estado_em_R']:<18} seq={r['seq']} confirmado={r['confirmado']} "
                  f"envios={r['envios_cliente']} tentativas={r['tentativas_store']} "
                  f"desconhecidas={r['tentativas_desconhecidas']} dedup={r['deduplicado']} "
                  f"réplicas={r['replicas_contatadas']}")
    print(f"\nRESULTADO: {'APROVADO' if ok_all else 'REPROVADO'}")
    return 0 if ok_all else 1


def run(logdir: Path) -> int:
    res = analyze(logdir)
    (logdir / "summary.json").write_text(json.dumps(
        {"checks": [{"name": n, "ok": o, "detail": d} for n, o, d in res["checks"]],
         "metrics": res["metrics"], "timeline": res["timeline"], "requests": res["requests"]},
        indent=1, ensure_ascii=False), encoding="utf-8")
    return report(res)


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("uso: python scripts/tp3_verify.py logs/<run_id>")
    sys.exit(run(Path(sys.argv[1])))
