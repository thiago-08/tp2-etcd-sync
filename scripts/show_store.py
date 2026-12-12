#!/usr/bin/env python3
"""Mostra o estado de cada réplica do Cluster Store (para a demonstração ao vivo do TP3).

    python scripts/show_store.py            # uma vez
    python scripts/show_store.py --watch    # atualiza a cada 0,5 s

Para cada membro: papel (líder/seguidor/sem líder/fora do ar), mandato Raft (term), índice Raft confirmado,
revisão MVCC e o conteúdo de R lido LOCALMENTE (leitura serializável: o que aquela cópia guarda, que pode
estar atrasado). Embaixo, a leitura LINEARIZÁVEL (só responde com quórum) e as últimas operações do histórico.
"""
import argparse
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from clustersync.store import member_names, member_status, parse_endpoints, read_state  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--endpoints", default="store1=localhost:23791,store2=localhost:23792,store3=localhost:23793")
    ap.add_argument("--watch", action="store_true")
    ap.add_argument("--last", type=int, default=5, help="quantas operações do histórico mostrar")
    a = ap.parse_args()
    eps = parse_endpoints(a.endpoints)
    names = {}
    while True:
        names = member_names(eps) or names
        lines = [f"{'membro':<8} {'papel':<11} {'term':>4} {'raft_idx':>8} {'revisão':>7} {'contador':>8}  digest"]
        for ep in eps:
            try:
                s = member_status(ep, timeout=0.5)
                role = ("LÍDER" if s["leader"] == s["member_id"] else
                        "sem líder" if s["leader"] == "0" else "seguidor")
                try:
                    r = read_state(ep, serializable=True, timeout=0.5)
                    cnt, dig = r["counter"], r["digest"]
                except Exception:  # noqa: BLE001
                    cnt, dig = "?", "?"
                lines.append(f"{ep.name:<8} {role:<11} {s['raft_term']:>4} {s['raft_index']:>8} "
                             f"{s['revision']:>7} {cnt:>8}  {dig}")
            except Exception:  # noqa: BLE001
                lines.append(f"{ep.name:<8} {'FORA DO AR':<11}")
        lin = None
        for ep in eps:
            try:
                lin = read_state(ep, serializable=False, timeout=1.0)
                break
            except Exception:  # noqa: BLE001
                continue
        if lin:
            lines.append(f"\nLeitura linearizável (via {lin['endpoint']}): contador = {lin['counter']}, "
                         f"revisão = {lin['revision']}, term = {lin['raft_term']}")
            for seq in list(lin["log"])[-a.last:]:
                e = lin["log"][seq]
                lines.append(f"  log/{int(seq):08d}  {e['request_id']:<7} nó={e['node']:<6} mod_rev={e['mod_revision']}")
        else:
            lines.append("\nLeitura linearizável: SEM QUÓRUM (escritas e leituras linearizáveis bloqueadas)")
        if a.watch:
            print("\033[2J\033[H", end="")
        print("\n".join(lines), flush=True)
        if not a.watch:
            return
        time.sleep(0.5)


if __name__ == "__main__":
    main()
