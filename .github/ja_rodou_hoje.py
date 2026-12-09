# -*- coding: utf-8 -*-
"""
Trava da carga diária + recuperação de dia perdido.

1) Trava: o workflow tem 3 horários agendados por dia (o agendador do GitHub
   atrasa e às vezes descarta disparos). Uma carga diária por dia (horário de
   Brasília): os disparos seguintes saem sem fazer nada se já houver carga do
   dia CONCLUÍDA COM SUCESSO ou em andamento. Se a anterior FALHOU (ex.:
   Google/API fora do ar, token recusado), o próximo horário tenta de novo — a
   gravação não duplica linhas.

2) Recuperação: olha os últimos JANELA_DIAS dias de dados (o dia que cada
   carga processa é "ontem" em UTC, no momento em que o script roda). Se algum
   ficou sem carga com sucesso — os 3 horários falharam, ou o atraso do
   agendador fez a carga "pular" um dia —, devolve o mais antigo em
   recuperar=AAAA-MM-DD e o workflow roda o script de novo para esse dia (um
   dia por execução; os próximos horários pegam os seguintes).

O que conta como dia carregado (passo concluído com sucesso):
  - "Executar script" numa "carga diária" -> dia = data UTC do início do passo - 1
  - "Executar script" num "reprocessamento AAAA-MM-DD" (manual, só com a data)
  - "Recuperar dia AAAA-MM-DD"
Execuções que só pularam na trava não contam: o passo "Executar script" delas
fica como 'skipped'.

Escreve pular=true|false e recuperar=AAAA-MM-DD|'' em $GITHUB_OUTPUT.
Na dúvida (API do GitHub indisponível), roda a carga e não recupera nada.
"""
import json
import os
import re
import urllib.request
from datetime import date, datetime, timedelta, timezone

BRT = timezone(timedelta(hours=-3))
JANELA_DIAS = 5  # quantos dias para trás (antes de ontem) verificar
PASSO_CARGA = "Executar script"
RE_REPROC = re.compile(r"^reprocessamento (\d{4}-\d{2}-\d{2})$")
RE_RECUPERAR = re.compile(r"^Recuperar dia (\d{4}-\d{2}-\d{2})$")

repo = os.environ.get("GITHUB_REPOSITORY", "")
run_id = int(os.environ.get("GITHUB_RUN_ID") or 0)
token = os.environ.get("GH_TOKEN", "")


def api(caminho):
    req = urllib.request.Request(
        f"https://api.github.com/repos/{repo}/{caminho}",
        headers={"Authorization": f"Bearer {token}",
                 "Accept": "application/vnd.github+json"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.load(r)


def _ts(valor):
    return datetime.strptime(valor, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)


def passos(run):
    """Lista de passos (name, conclusion, started_at) de todos os jobs da execução."""
    jobs = api(f"actions/runs/{run['id']}/jobs?per_page=100")["jobs"]
    return [s for j in jobs for s in (j.get("steps") or [])]


def carga_ok(steps):
    return any(s["name"] == PASSO_CARGA and s.get("conclusion") == "success" for s in steps)


def dias_carregados(run, steps):
    """Dias de dados gravados com sucesso por esta execução."""
    dias = set()
    titulo = run.get("display_title") or ""
    m = RE_REPROC.match(titulo)
    for s in steps:
        if s.get("conclusion") != "success":
            continue
        if s["name"] == PASSO_CARGA:
            if m:
                dias.add(date.fromisoformat(m.group(1)))
            elif titulo == "carga diária" and s.get("started_at"):
                dias.add(_ts(s["started_at"]).date() - timedelta(days=1))
        r = RE_RECUPERAR.match(s["name"])
        if r:
            dias.add(date.fromisoformat(r.group(1)))
    return dias


def decidir(runs, steps_de, agora):
    """
    runs: execuções anteriores do workflow (já sem a atual), da API.
    steps_de: função run -> lista de passos.
    Devolve (pular, recuperar, mensagens).
    """
    msgs = []
    hoje_brt = agora.astimezone(BRT).date()
    inicio_hoje = datetime(hoje_brt.year, hoje_brt.month, hoje_brt.day,
                           tzinfo=BRT).astimezone(timezone.utc)

    carregados, em_andamento_hoje, ok_hoje, falhas_hoje = set(), False, False, 0
    for run in runs:
        de_hoje = (run.get("display_title") == "carga diária"
                   and _ts(run["created_at"]) >= inicio_hoje)
        if run.get("status") != "completed":
            if de_hoje:
                em_andamento_hoje = True
            continue
        steps = steps_de(run)
        carregados |= dias_carregados(run, steps)
        if de_hoje:
            if carga_ok(steps):
                ok_hoje = True
            elif not any(s["name"] == PASSO_CARGA and s.get("conclusion") == "skipped"
                         for s in steps):
                falhas_hoje += 1

    pular = ok_hoje or em_andamento_hoje
    msgs.append(f"Carga diária de hoje ({hoje_brt}): "
                f"{'concluída com sucesso' if ok_hoje else 'em andamento' if em_andamento_hoje else 'ainda não feita'}"
                f"; tentativas com falha: {falhas_hoje}")

    # Dia que esta execução carrega = ontem em UTC (se não pular; se pular, a
    # próxima carga cobre). Verifica só os dias anteriores a ele.
    ontem_utc = agora.date() - timedelta(days=1)
    janela = [ontem_utc - timedelta(days=i) for i in range(JANELA_DIAS, 0, -1)]
    faltando = [d for d in janela if d not in carregados]
    recuperar = faltando[0] if faltando else None
    msgs.append(f"Dias sem carga nos últimos {JANELA_DIAS} (antes de {ontem_utc}): "
                f"{', '.join(map(str, faltando)) or 'nenhum'}")
    return pular, recuperar, msgs


def main():
    agora = datetime.now(timezone.utc)
    pular, recuperar = False, None
    try:
        desde = (agora - timedelta(days=JANELA_DIAS + 3)).strftime("%Y-%m-%dT%H:%M:%SZ")
        runs, pagina = [], 1
        while True:
            lote = api(f"actions/workflows/main.yml/runs?per_page=100&page={pagina}"
                       f"&created=>={desde}")["workflow_runs"]
            runs += lote
            if len(lote) < 100:
                break
            pagina += 1
        anteriores = [x for x in runs if x["id"] < run_id]
        pular, recuperar, msgs = decidir(anteriores, passos, agora)
        print("\n".join(msgs))
    except Exception as exc:  # na dúvida, roda a carga e não recupera
        print(f"Não consegui consultar execuções anteriores ({exc}); seguindo com a carga")
        pular, recuperar = False, None

    print("PULAR: a carga de hoje já foi feita" if pular else "Rodando a carga diária")
    if recuperar:
        print(f"RECUPERAR: reprocessando o dia {recuperar}, que ficou sem carga")
    with open(os.environ["GITHUB_OUTPUT"], "a") as f:
        f.write(f"pular={'true' if pular else 'false'}\n")
        f.write(f"recuperar={recuperar.isoformat() if recuperar else ''}\n")


if __name__ == "__main__":
    main()
