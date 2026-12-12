#!/usr/bin/env python3
"""Coleta as evidências do TP3 em evidencias/tp3/ e gera evidencias/tp3/RESULTADOS.md.

    python scripts/tp3_collect.py                  # a partir de logs/tp3-*/
    python scripts/tp3_collect.py --from-evidence  # só regenera o RESULTADOS.md

Para cada (cenário, semente) vale a execução mais recente. Guarda em evidencias/tp3/<cenário>/semente<N>/:
summary.json, store_final.json, run_config.json, controller.jsonl e observer.jsonl de todas as repetições;
logs completos dos nós e clientes só da semente 1.
"""
import argparse
import json
import shutil
import statistics
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
EVID = ROOT / "evidencias" / "tp3"
ORDER = ["base", "m1-leader", "m1-follower", "m2-leader", "m2-follower", "m3-leader", "m3-follower",
         "m3-ack-lost", "quorum-loss"]
DESC = {
    "base": "sem falha (referência)",
    "m1-leader": "momento 1 — sem operação em andamento, cai o líder",
    "m1-follower": "momento 1 — sem operação em andamento, cai um seguidor",
    "m2-leader": "momento 2 — pedido recebido por um seguidor e encaminhado; líder isolado e depois cai",
    "m2-follower": "momento 2 — pedido recebido por um seguidor isolado dos pares; o seguidor cai",
    "m3-leader": "momento 3 — líder grava no próprio log, propagação interrompida; líder cai",
    "m3-follower": "momento 3 — um seguidor isolado durante a propagação; líder confirma com 2 de 3",
    "m3-ack-lost": "momento 3 — confirmada pela maioria, líder cai antes de a resposta chegar (resposta perdida)",
    "quorum-loss": "extensão — caem 2 membros (líder + seguidor): sem quórum",
}
SMALL = ["summary.json", "store_final.json", "run_config.json", "controller.jsonl", "observer.jsonl"]


def collect():
    latest = {}
    for d in sorted((ROOT / "logs").glob("tp3-*")):
        if not (d / "summary.json").exists() or not (d / "run_config.json").exists():
            continue
        cfg = json.loads((d / "run_config.json").read_text())
        latest[(cfg["scenario"], cfg["seed"])] = d  # ordem do nome = ordem cronológica
    for (sc, seed), d in sorted(latest.items()):
        dst = EVID / sc / f"semente{seed}"
        if dst.exists():
            shutil.rmtree(dst)
        dst.mkdir(parents=True)
        files = list(d.glob("*.jsonl")) + list(d.glob("*.json")) if seed == 1 else [d / f for f in SMALL]
        for f in files:
            if f.exists() and f.suffix in (".json", ".jsonl"):
                shutil.copy2(f, dst / f.name)
        (dst / "ORIGEM.txt").write_text(f"logs/{d.name}\n")
    print(f"{len(latest)} execuções copiadas para {EVID.relative_to(ROOT)}")


def fmt(v, nd=2):
    if v is None:
        return "-"
    if isinstance(v, bool):
        return "sim" if v else "não"
    if isinstance(v, float):
        return f"{v:.{nd}f}"
    return str(v)


def mean(vals):
    vals = [v for v in vals if isinstance(v, (int, float)) and not isinstance(v, bool)]
    return round(statistics.mean(vals), 3) if vals else None


def report():
    rows = {}
    for f in sorted(EVID.glob("*/semente*/summary.json")):
        sc, seed = f.parent.parent.name, int(f.parent.name.replace("semente", ""))
        rows.setdefault(sc, {})[seed] = json.loads(f.read_text())
    out = ["# TP3 — Resultados dos experimentos (família F2: elemento do Cluster Store)", "",
           "Gerado por `scripts/tp3_collect.py` a partir de `evidencias/tp3/*/semente*/summary.json` "
           "(verificador `scripts/tp3_verify.py`). Carga em todas as execuções: 5 clientes × 10 pedidos, "
           "pausa de 1–5 s entre pedidos, 5 nós do Cluster Sync, Store com 3 membros etcd v3.5.17, falha na "
           "12ª escrita em R. Tempos de falha medidos no relógio do observador; latências no relógio de cada "
           "processo.", ""]
    head = ("| semente | verificação | concluídos | aplicados 1× | >1× | não aplic. | confirmadas perdidas | "
            "reenvios cliente | tentativas extra | desconhecidas | dedup. | eleição (s) | recuperação (s) | "
            "sem atender (s) | reintegração (s) | lat. mediana (s) | lat. p95 (s) | réplicas convergem |")
    sep = "|" + "---|" * (head.count("|") - 1)
    for sc in [s for s in ORDER if s in rows] + [s for s in rows if s not in ORDER]:
        out += [f"## {sc} — {DESC.get(sc, '')}", "", head, sep]
        agg = []
        for seed in sorted(rows[sc]):
            s = rows[sc][seed]
            m, fz = s["metrics"], s["metrics"].get("falha") or {}
            ok = all(c["ok"] is not False for c in s["checks"])
            conv = next((c["ok"] for c in s["checks"] if c["name"].startswith("Réplicas convergentes")), None)
            st = m["estado_em_R"]
            vals = [m["pedidos_concluidos"], st.get("aplicado_uma_vez", 0), st.get("aplicado_mais_de_uma_vez", 0),
                    st.get("nao_aplicado", 0), m["confirmadas_perdidas"], m["reenvios_cliente"],
                    m["tentativas_extra_store"], m["tentativas_resultado_desconhecido"], m["deduplicacoes"],
                    fz.get("eleicao_s"), fz.get("recuperacao_app_s"), fz.get("tempo_sem_atender_s"),
                    fz.get("reintegracao_alcance_s"), m["latencia_cliente_mediana_s"], m["latencia_cliente_p95_s"]]
            agg.append(vals)
            out.append(f"| {seed} | {'APROVADO' if ok else 'REPROVADO'} | " +
                       " | ".join(fmt(v) for v in vals) + f" | {fmt(conv)} |")
        if len(agg) > 1:
            out.append("| **média** | | " + " | ".join(fmt(mean(col)) for col in zip(*agg)) + " | |")
        # pedido da falha (semente 1): tentativas, resultados e réplicas contatadas
        s1 = rows[sc].get(1)
        if s1 and (s1["metrics"].get("falha") or {}).get("pedido_da_falha"):
            fz = s1["metrics"]["falha"]
            rid = fz["pedido_da_falha"]
            req = next((r for r in s1["requests"] if r["request_id"] == rid), {})
            out += ["", f"Semente 1 — pedido atingido pela falha: **{rid}** → {req.get('estado_em_R')} (seq "
                    f"{req.get('seq')}), confirmado = {fmt(req.get('confirmado'))}, envios do cliente = "
                    f"{req.get('envios_cliente')}, tentativas no Store = {req.get('tentativas_store')} "
                    f"(desconhecidas = {req.get('tentativas_desconhecidas')}, deduplicado = "
                    f"{fmt(req.get('deduplicado'))}), réplicas contatadas = {', '.join(req.get('replicas_contatadas', []))}, "
                    f"latência no Store = {fmt(fz.get('latencia_store_pedido_da_falha_s'))} s. "
                    f"Novo líder: {fz.get('novo_lider') or ('mantido' if fz.get('lider_mantido') else '-')}; "
                    f"reintegração: membro alcançou o líder em {fmt(fz.get('reintegracao_alcance_s'))} s."]
            if fz.get("sondagem_sem_quorum"):
                for p in fz["sondagem_sem_quorum"]:
                    out.append(f"Sondagem sem quórum em {p['endpoint']}: leitura serializável = "
                               f"{json.dumps(p['serializable'], ensure_ascii=False)}; linearizável = "
                               f"{json.dumps(p['linearizable'], ensure_ascii=False)}.")
        out.append("")
    (EVID / "RESULTADOS.md").write_text("\n".join(out), encoding="utf-8")
    print(f"gerado {(EVID / 'RESULTADOS.md').relative_to(ROOT)}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--from-evidence", action="store_true")
    a = ap.parse_args()
    if not a.from_evidence:
        collect()
    report()
