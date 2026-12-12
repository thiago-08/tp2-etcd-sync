# TP3 — Comandos usados para gerar as evidências

```bash
python3 -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt
docker pull quay.io/coreos/etcd:v3.5.17
docker compose -f docker-compose.tp3.yml build                 # imagem tp2-etcd-sync:latest (Dockerfile do repositório)
scripts/tp3_series.sh all --no-build                          # 9 cenários × sementes 1, 2, 3 (todas as opções no padrão)
python scripts/tp3_collect.py                                  # copia para evidencias/tp3/ e gera RESULTADOS.md
```

* Opções efetivas de cada execução: `evidencias/tp3/<cenário>/semente<N>/run_config.json`.
* Pasta de origem de cada execução em `logs/`: `ORIGEM.txt`.
* Ambiente das evidências: Linux (kernel 6.x), Docker Engine com Compose v2, Python 3.13 no host (orquestrador,
  verificador) e 3.12 nos contêineres, etcd v3.5.17.
* Nesse ambiente, a rede só saía por um proxy. Por isso a imagem da aplicação foi construída à parte, com os mesmos
  `requirements.txt` e código, e as execuções usaram `--no-build`. Numa máquina comum, `python scripts/tp3_run.py`
  constrói a imagem sozinho com o `Dockerfile` do repositório.
