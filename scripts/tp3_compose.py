#!/usr/bin/env python3
"""Gera o docker-compose do TP3: Cluster Sync (TP2) + Cluster Store replicado (etcd, 3 membros).

Uso:  python scripts/tp3_compose.py --nodes 5 --clients 5 > docker-compose.tp3.yml

Serviços
  etcd-sync          1 membro  -> só o mutex do Cluster Sync (/clustersync/...), como no TP2
  store1..store3     3 membros -> Cluster Store (R em /store/R/...), Raft com quórum de 2
  observer           BEGIN/END e eventos do controlador de falhas
  node1..nodeN       Cluster Sync (acquire no etcd-sync -> escrita em R no Store -> release)
  client1..clientM   cliente i conhece só o nó ((i-1) mod N)+1

Redes
  appnet   clientes <-> nós <-> observador <-> porta de CLIENTE do etcd (2379)
  peernet  tráfego Raft entre store1..3 (porta 2380, apelidos storeX-peer, só existem nesta rede)
  Desconectar um membro da peernet isola-o dos outros membros (omissão de mensagens Raft) sem impedir
  que um nó do Sync entregue a ele um pedido: é assim que os momentos 2 e 3 da família F2 são provocados.

Persistência: cada membro grava WAL + snapshot em um volume próprio (storeX-data); `docker kill` +
`docker start` simula queda e reintegração do processo com o disco preservado.
"""
import argparse

ETCD_IMAGE = "quay.io/coreos/etcd:v3.5.17"
APP_IMAGE = "tp2-etcd-sync:latest"
STORE_MEMBERS = 3
# temporizadores do Raft no etcd (valores padrão, declarados explicitamente)
HEARTBEAT_MS, ELECTION_MS, SNAPSHOT_COUNT = 100, 1000, 100000

NODE_ENV = ["SYNC_MODE", "RUN_MODE", "SEED", "RUN_ID", "CS_MIN", "CS_MAX", "SEMAPHORE_K", "STAGE_MIN",
            "STAGE_MAX", "STORE_ATTEMPT_TIMEOUT", "STORE_DEADLINE", "FAULT_HOOK_URL"]
CLIENT_ENV = ["SEED", "RUN_ID", "START_AT", "REQUESTS", "THINK_MIN", "THINK_MAX", "HEAVY_CLIENT",
              "HEAVY_REQUESTS", "HEAVY_THINK_MIN", "HEAVY_THINK_MAX", "MAX_SENDS", "RESEND_WAIT"]
DEFAULTS = {
    "SYNC_MODE": "etcd", "RUN_MODE": "docker", "SEED": "1", "RUN_ID": "tp3", "CS_MIN": "0.2", "CS_MAX": "1.0",
    "SEMAPHORE_K": "0", "STAGE_MIN": "0.2", "STAGE_MAX": "1.0", "STORE_ATTEMPT_TIMEOUT": "3.0",
    "STORE_DEADLINE": "20.0", "FAULT_HOOK_URL": "", "START_AT": "0", "REQUESTS": "10", "THINK_MIN": "1.0",
    "THINK_MAX": "5.0", "HEAVY_CLIENT": "", "HEAVY_REQUESTS": "30", "HEAVY_THINK_MIN": "0.0",
    "HEAVY_THINK_MAX": "0.3", "MAX_SENDS": "20", "RESEND_WAIT": "1.0",
}


def var(name: str) -> str:
    return f"${{{name}:-{DEFAULTS[name]}}}"


def store_endpoints() -> str:
    return ",".join(f"store{i}=store{i}:2379" for i in range(1, STORE_MEMBERS + 1))


def app(command: str, build: bool = False) -> list[str]:
    head = ["    build: .", f"    image: {APP_IMAGE}"] if build else [
        f"    image: {APP_IMAGE}", "    pull_policy: never  # imagem local, construída pelo serviço observer"]
    return [*head, '    user: "${LOCAL_UID:-1000}:${LOCAL_GID:-1000}"',
            f"    command: python -m clustersync.{command}",
            "    volumes:", "      - ./logs:/app/logs",
            "    networks: [appnet]",
            "    extra_hosts: ['host.docker.internal:host-gateway']  # controlador de falhas roda no host"]


def generate(nodes: int, clients: int) -> str:
    cluster = ",".join(f"store{i}=http://store{i}-peer:2380" for i in range(1, STORE_MEMBERS + 1))
    L = [
        "# GERADO por scripts/tp3_compose.py — não edite à mão.",
        "name: tp3",
        "networks:",
        "  appnet: {name: tp3_appnet}",
        "  peernet: {name: tp3_peernet}",
        "volumes:",
        *[f"  store{i}-data: {{}}" for i in range(1, STORE_MEMBERS + 1)],
        "services:",
        "  etcd-sync:  # Cluster Sync: mutex do TP2 (namespace /clustersync/)",
        f"    image: {ETCD_IMAGE}",
        "    container_name: tp3-etcd-sync",
        "    command: [etcd, --name, sync, --data-dir, /etcd-data,",
        "              --listen-client-urls, 'http://0.0.0.0:2379', --advertise-client-urls, 'http://etcd-sync:2379']",
        "    networks: [appnet]",
        '    ports: ["${SYNC_HOST_PORT:-23790}:2379"]',
        "",
    ]
    for i in range(1, STORE_MEMBERS + 1):
        L += [
            f"  store{i}:  # Cluster Store: réplica de R (namespace /store/R/)",
            f"    image: {ETCD_IMAGE}",
            f"    container_name: tp3-store{i}",
            f"    command: [etcd, --name, store{i}, --data-dir, /etcd-data,",
            "              --listen-client-urls, 'http://0.0.0.0:2379',",
            f"              --advertise-client-urls, 'http://store{i}:2379',",
            "              --listen-peer-urls, 'http://0.0.0.0:2380',",
            f"              --initial-advertise-peer-urls, 'http://store{i}-peer:2380',",
            f"              --initial-cluster, '{cluster}',",
            "              --initial-cluster-state, new, --initial-cluster-token, tp3-store,",
            f"              --heartbeat-interval, '{HEARTBEAT_MS}', --election-timeout, '{ELECTION_MS}',",
            f"              --snapshot-count, '{SNAPSHOT_COUNT}']",
            f"    volumes: ['store{i}-data:/etcd-data']",
            "    networks:",
            "      appnet: {}",
            f"      peernet: {{aliases: [store{i}-peer]}}",
            f'    ports: ["${{STORE{i}_HOST_PORT:-2379{i}}}:2379"]',
            "",
        ]
    L += ["  observer:", *app("observer", build=True), '    ports: ["${OBSERVER_HOST_PORT:-18080}:8000"]',
          "    environment:", "      OBSERVER_PORT: 8000", "      LOG_DIR: /app/logs/${RUN_ID:-tp3}", ""]
    for i in range(1, nodes + 1):
        L += [f"  node{i}:", *app("node"), "    depends_on: [etcd-sync, observer]", "    environment:",
              f"      NODE_ID: node{i}", "      NODE_PORT: 9000",
              "      ETCD_HOST: etcd-sync", "      ETCD_PORT: 2379",
              f"      STORE_ENDPOINTS: {store_endpoints()}",
              "      OBSERVER_URL: http://observer:8000", "      LOG_DIR: /app/logs/${RUN_ID:-tp3}"]
        L += [f"      {k}: {var(k)}" for k in NODE_ENV]
        L.append("")
    for j in range(1, clients + 1):
        target = (j - 1) % nodes + 1
        L += [f"  client{j}:", *app("client"), f"    depends_on: [node{target}]", "    environment:",
              f"      CLIENT_ID: c{j}", f"      NODE_URL: http://node{target}:9000",
              "      LOG_DIR: /app/logs/${RUN_ID:-tp3}"]
        L += [f"      {k}: {var(k)}" for k in CLIENT_ENV]
        L.append("")
    return "\n".join(L)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--nodes", type=int, default=5)
    ap.add_argument("--clients", type=int, default=5)
    a = ap.parse_args()
    print(generate(a.nodes, a.clients))
