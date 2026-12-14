"""Previsao sazonal ECMWF SEAS5 (media dos 51 membros), diaria por municipio.
Roda 1x por mes (dia 6). Precisa do token da CDS na variavel de ambiente CDSAPI_KEY
e de aceitar a licenca do conjunto 'seasonal-original-single-levels' no site da CDS.
Saida: saida/seas5_ultimo.parquet (cod_ibge, data, tmax, tmin, chuva, rodada)
"""
import os, sys, tempfile
from collections import defaultdict
import numpy as np, pandas as pd
from comum import municipios, grade, iter_grib, nos_pontos, diario, finalizar, log, SAIDA, CAIXA

MUN = municipios()
GRADE = grade()
DIAS = 130          # cobre hoje + 90 dias mesmo no fim do mes


VARS = ["maximum_2m_temperature_in_the_last_24_hours", "minimum_2m_temperature_in_the_last_24_hours",
        "total_precipitation"]


import json

VERSAO = 2          # mude para reprocessar o mesmo mes
PEDIDOS = os.path.join(SAIDA, "seas5_pedidos.json")
ULTIMO = os.path.join(SAIDA, "seas5_ultimo.parquet")
ULTIMO_GRADE = os.path.join(SAIDA, "seas5_grade.parquet")   # mesmo conteudo nos pontos da grade (previsao por fazenda)


def cliente():
    from ecmwf.datastores import Client
    return Client(url=os.environ.get("CDSAPI_URL", "https://cds.climate.copernicus.eu/api"),
                  key=os.environ["CDSAPI_KEY"], timeout=120, maximum_tries=5, retry_after=30)


def pedido(rodada, var):
    return {"originating_centre": "ecmwf", "system": "51", "variable": [var],
            "year": [str(rodada.year)], "month": [f"{rodada.month:02d}"], "day": ["01"],
            "leadtime_hour": [str(h) for h in range(24, 24 * DIAS + 1, 24)],
            "area": [CAIXA["lat_max"], CAIXA["lon_min"], CAIXA["lat_min"], CAIXA["lon_max"]],
            "data_format": "grib"}


def _serie(regs_dict, rodada, dividir=True, pts=None):
    """regs_dict: {(nome, ini, fim): valores} -> DataFrame diario por municipio (ou por celula da grade)."""
    pts = MUN if pts is None else pts
    regs, acum = [], {}
    for (nome, ini, fim), v in regs_dict.items():
        if nome in ("mx2t24", "tmax"):
            regs.append(("tmax", fim - 24, fim, v))
        elif nome in ("mn2t24", "tmin"):
            regs.append(("tmin", fim - 24, fim, v))
        elif nome == "tp":
            acum[fim] = v * 1000.0  # SEAS5: m
    p = sorted(acum)
    if p and p[0] != 0:
        acum[0] = np.zeros(len(pts)); p = [0] + p
    for a, b in zip(p[:-1], p[1:]):
        regs.append(("chuva", a, b, acum[b] - acum[a]))
    d = diario(regs, rodada, len(pts), dividir=dividir)
    if pts is MUN:
        return finalizar(d, MUN)
    d["celula"] = pts.celula.values[d.pop("ponto").values]
    for c in ("tmax", "tmin", "chuva"):
        d[c] = d[c].astype("float64").round(1).astype("float32")
    return d[["celula", "data", "tmax", "tmin", "chuva"]]


def processar(arquivos, rodada):
    """SEAS5 = media dos 51 membros; SEAS5_CTRL = membro de controle (um cenario com dias secos e de chuva)."""
    soma, cont, ctrl = defaultdict(float), defaultdict(int), {}
    soma_g, ctrl_g = defaultdict(float), {}
    for m in (m for a in arquivos for m in iter_grib(a)):
        k = (m["nome"], m["ini_h"], m["fim_h"])
        v = nos_pontos(m, MUN)
        soma[k] = soma[k] + v
        soma_g[k] = soma_g[k] + nos_pontos(m, GRADE)
        cont[k] += 1
        if m["membro"] == 0:          # controle: celula mais proxima, sem suavizar (mantem dias secos)
            ctrl[k] = nos_pontos(m, MUN, modo="vizinho")
            ctrl_g[k] = nos_pontos(m, GRADE, modo="vizinho")
    media = _serie({k: soma[k] / cont[k] for k in soma}, rodada).assign(modelo="SEAS5")
    partes = [media]
    if ctrl:
        partes.append(_serie(ctrl, rodada, dividir=False).assign(modelo="SEAS5_CTRL"))
    df = pd.concat(partes, ignore_index=True)
    df["rodada"] = rodada.date()
    df["versao"] = VERSAO
    df.to_parquet(ULTIMO, index=False, compression="zstd")
    g = pd.concat([_serie({k: soma_g[k] / cont[k] for k in soma_g}, rodada, pts=GRADE).assign(modelo="SEAS5"),
                   _serie(ctrl_g, rodada, dividir=False, pts=GRADE).assign(modelo="SEAS5_CTRL")], ignore_index=True)
    g["rodada"] = rodada.date()
    g.to_parquet(ULTIMO_GRADE, index=False, compression="zstd")
    log("SEAS5 grade salvo", len(g), "linhas")
    log("SEAS5 salvo", len(df), "linhas", df.groupby("modelo").size().to_dict())


def main():
    """Nao fica esperando a fila da CDS: envia os pedidos, guarda os IDs e confere nas proximas execucoes."""
    hoje = pd.Timestamp.now("UTC").tz_localize(None).normalize()
    inicio = hoje.replace(day=1)
    rodada = inicio if hoje.day >= 6 else (inicio - pd.Timedelta(days=1)).replace(day=1)   # sai no dia 5
    if os.path.exists(ULTIMO) and str(pd.read_parquet(ULTIMO, columns=["rodada"]).rodada.iloc[0]) == str(rodada.date()) \
            and VERSAO in set(pd.read_parquet(ULTIMO).get("versao", pd.Series(dtype=int))) \
            and os.path.exists(ULTIMO_GRADE):
        log("SEAS5 de", rodada.date(), "ja esta pronto"); return
    est = json.load(open(PEDIDOS)) if os.path.exists(PEDIDOS) else {}
    if est.get("rodada") != str(rodada.date()):
        est = {"rodada": str(rodada.date()), "ids": {}}
    c = cliente()
    prontos = {}
    for var in VARS:
        rid = est["ids"].get(var)
        try:
            status = c.get_remote(rid).status if rid else None
        except Exception as e:          # pedido antigo que a CDS ja apagou: pede de novo
            log(var, rid, "indisponivel:", repr(e)[:120]); status = None
        log(var, rid, status)
        if status in (None, "failed", "rejected", "dismissed", "deleted"):
            r = c.submit("seasonal-original-single-levels", pedido(rodada, var))
            est["ids"][var] = r.request_id
            log("pedido enviado:", var, r.request_id)
        elif status == "successful":
            prontos[var] = rid
    json.dump(est, open(PEDIDOS, "w"))
    if len(prontos) < len(VARS):
        log("aguardando a fila da CDS; confiro de novo na proxima execucao"); return
    with tempfile.TemporaryDirectory() as tmp:
        arquivos = []
        try:
            for i, var in enumerate(VARS):
                alvo = os.path.join(tmp, f"seas5_{i}.grib")
                c.get_remote(prontos[var]).download(alvo)
                arquivos.append(alvo)
        except Exception as e:        # resultado antigo que a CDS ja apagou: pede tudo de novo
            log("resultado indisponivel na CDS (", repr(e)[:150], "); enviando os pedidos de novo")
            for var in VARS:
                est["ids"][var] = c.submit("seasonal-original-single-levels", pedido(rodada, var)).request_id
            json.dump(est, open(PEDIDOS, "w"))
            return
        processar(arquivos, rodada)


if __name__ == "__main__":
    main()
