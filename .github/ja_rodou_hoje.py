# -*- coding: utf-8 -*-
"""
Trava da carga diária: o workflow tem 3 horários agendados por dia (o
agendador do GitHub atrasa e às vezes descarta disparos). Uma carga diária
por dia (horário de Brasília): os disparos seguintes saem sem fazer nada se já
houver carga do dia CONCLUÍDA COM SUCESSO ou em andamento. Se a anterior
FALHOU (ex.: Google/API fora do ar, token recusado), o próximo horário tenta de
novo — a gravação não duplica linhas.
Execuções manuais de reprocessamento (com data/etapas) não contam.
Escreve pular=true|false em $GITHUB_OUTPUT.
"""
import json
import os
import urllib.request
from datetime import datetime, timedelta, timezone

BRT = timezone(timedelta(hours=-3))
repo = os.environ["GITHUB_REPOSITORY"]
run_id = int(os.environ["GITHUB_RUN_ID"])
token = os.environ["GH_TOKEN"]

hoje = datetime.now(BRT).date()
inicio = datetime(hoje.year, hoje.month, hoje.day, tzinfo=BRT).astimezone(timezone.utc)
url = (f"https://api.github.com/repos/{repo}/actions/workflows/main.yml/runs"
       f"?per_page=50&created=>={inicio.strftime('%Y-%m-%dT%H:%M:%SZ')}")
req = urllib.request.Request(url, headers={"Authorization": f"Bearer {token}",
                                           "Accept": "application/vnd.github+json"})
pular = False
try:
    with urllib.request.urlopen(req, timeout=30) as r:
        runs = json.load(r)["workflow_runs"]
    anteriores = [
        x for x in runs
        if x["id"] != run_id and x["id"] < run_id
        and x.get("display_title") == "carga diária"
    ]
    ok = [x for x in anteriores
          if x.get("status") != "completed" or x.get("conclusion") == "success"]
    falhas = len(anteriores) - len(ok)
    pular = bool(ok)
    print(f"Cargas diárias anteriores hoje ({hoje}): {len(ok)} com sucesso/em andamento, "
          f"{falhas} com falha/cancelada")
    if falhas and not ok:
        print("A carga anterior de hoje falhou: tentando de novo")
except Exception as exc:  # na dúvida, roda
    print(f"Não consegui consultar execuções anteriores ({exc}); seguindo com a carga")

print("PULAR: a carga de hoje já foi feita" if pular else "Rodando a carga diária")
with open(os.environ["GITHUB_OUTPUT"], "a") as f:
    f.write(f"pular={'true' if pular else 'false'}\n")
