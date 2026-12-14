"""Previsao diaria por municipio (5.570) e por modelo, ate 90 dias, a partir de dados brutos gratuitos.

Modelos
  IFS    ECMWF IFS 0,25 (dados abertos, 15 dias)
  AIFS   ECMWF AIFS 0,25 (IA, dados abertos, 15 dias)
  GFS    NOAA GFS 0,25 (16 dias)
  GEFS   NOAA GEFS media do ensemble 0,5 (35 dias)
  CFS    NOAA CFSv2, media das 4 rodadas do dia anterior (9 meses; usamos 90 dias)
  SEAS5  ECMWF SEAS5 (sazonal, media de 51 membros), gerado pelo seas5.py uma vez por mes
  CONSENSO  media ponderada dos modelos disponiveis, com pesos por prazo

Saida: saida/previsao_modelos.parquet  (cod_ibge, data, modelo, rodada, lead_dias, tmax, tmin, chuva)
"""
import os, sys, re, tempfile, datetime as dt
import numpy as np, pandas as pd
from comum import (municipios, grade, para_texto, baixar, paralelo, mensagens_grib, iter_grib, nos_pontos, diario,
                   finalizar, log, SAIDA)

HORIZONTE = 90
MUN = municipios()
N = len(MUN)
GRADE = grade()                 # pontos 0,25 grau do Brasil para a previsao por fazenda
_GRADE_GFS = {}
HOJE = (pd.Timestamp.now("UTC").tz_localize(None) + pd.Timedelta(hours=-3)).normalize()


# ------------------------------------------------------------------ ECMWF (IFS / AIFS)
def ecmwf(modelo):
    from ecmwf.opendata import Client
    passos = list(range(0, 145, 3)) + list(range(150, 361, 6)) if modelo == "ifs" else list(range(0, 361, 6))
    with tempfile.TemporaryDirectory() as tmp:
        alvo = os.path.join(tmp, "f.grib2")
        ok = False
        for atraso in (0, 1):
            data = (pd.Timestamp.now("UTC") - pd.Timedelta(days=atraso)).strftime("%Y%m%d")
            for fonte in ("ecmwf", "aws", "google", "azure"):      # portal do ECMWF e suas copias na nuvem
                try:
                    cli = Client(source=fonte, model=modelo if modelo == "ifs" else "aifs-single", resol="0p25")
                    cli.retrieve(date=data, time=0, type="fc", step=passos, param=["2t", "tp"], target=alvo)
                    ok = True
                    break
                except Exception as e:
                    log(modelo, data, fonte, "indisponivel:", str(e)[:120])
            if ok:
                break
        if not ok:
            return None
        rodada = pd.Timestamp(data)
        regs, acum = [], {}
        for m in iter_grib(alvo):
            v = nos_pontos(m, MUN)
            if m["nome"] == "2t":
                regs.append(("t", m["fim_h"], m["fim_h"], v))
            elif m["nome"] == "tp":
                acum[m["fim_h"]] = v * (1000.0 if m["unidade"] == "m" else 1.0)   # mm, acumulado desde o inicio
        p = sorted(acum)
        for a, b in zip(p[:-1], p[1:]):
            regs.append(("chuva", a, b, acum[b] - acum[a]))
    return rodada, regs


# ------------------------------------------------------------------ NOAA (GFS / GEFS / CFS)
def _linhas_idx(url_idx):
    txt = baixar(url_idx)
    if txt is None:
        return None
    linhas = [l.split(":") for l in txt.decode().strip().splitlines()]
    return [(int(l[1]), ":".join(l[3:])) for l in linhas]


def _faixas(idx, escolher):
    sel = []
    for k, (ini, desc) in enumerate(idx):
        if escolher(desc):
            fim = idx[k + 1][0] - 1 if k + 1 < len(idx) else None
            sel.append((ini, fim))
    return sel


def noaa_arquivo(url, escolher):
    """Baixa so as mensagens escolhidas (pelo .idx) e devolve as mensagens decodificadas."""
    idx = _linhas_idx(url + ".idx")
    if idx is None:
        return None
    blocos = [baixar(url, a, b) for a, b in _faixas(idx, escolher)]
    return mensagens_grib(b"".join(x for x in blocos if x))


def _acc6(desc):
    m = re.search(r"APCP:surface:(\d+)-(\d+) hour acc", desc)
    return bool(m) and int(m.group(2)) - int(m.group(1)) == 6


def escolhe_gfs(desc):
    return (desc.startswith(("TMAX:2 m above ground", "TMIN:2 m above ground"))) or _acc6(desc)


def noaa_registros(msgs, pts=None):
    regs = []
    for m in msgs:
        v = nos_pontos(m, MUN if pts is None else pts)
        var = {"tmax": "tmax", "tmin": "tmin", "tp": "chuva", "mx2t6": "tmax", "mn2t6": "tmin"}.get(m["nome"])
        if var is None and m["nome"].lower().startswith("tmax"):
            var = "tmax"
        if var is None and m["nome"].lower().startswith("tmin"):
            var = "tmin"
        if var:
            regs.append((var, m["ini_h"], m["fim_h"], v))
    return regs


def gfs():
    for atraso in (0, 1):
        d = (pd.Timestamp.now("UTC") - pd.Timedelta(days=atraso)).strftime("%Y%m%d")
        base = f"https://noaa-gfs-bdp-pds.s3.amazonaws.com/gfs.{d}/00/atmos/gfs.t00z.pgrb2.0p25.f"
        if _linhas_idx(base + "384.idx") is None:
            continue
        res = paralelo(lambda h: noaa_arquivo(f"{base}{h:03d}", escolhe_gfs), range(6, 385, 6))
        regs = [r for msgs in res if msgs for r in noaa_registros(msgs)]
        _GRADE_GFS["regs"] = (pd.Timestamp(d), [r for msgs in res if msgs for r in noaa_registros(msgs, GRADE)])
        return pd.Timestamp(d), regs
    return None


def gefs():
    for atraso in (0, 1):
        d = (pd.Timestamp.now("UTC") - pd.Timedelta(days=atraso)).strftime("%Y%m%d")
        base = f"https://noaa-gefs-pds.s3.amazonaws.com/gefs.{d}/00/atmos/pgrb2ap5/geavg.t00z.pgrb2a.0p50.f"
        if _linhas_idx(base + "840.idx") is None:
            continue
        res = paralelo(lambda h: noaa_arquivo(f"{base}{h:03d}", escolhe_gfs), range(6, 841, 6))
        regs = [r for msgs in res if msgs for r in noaa_registros(msgs)]
        return pd.Timestamp(d), regs
    return None


def cfs():
    """Media das 4 rodadas (00/06/12/18Z) do membro 01 de ontem (ensemble defasado)."""
    ontem = pd.Timestamp.now("UTC").tz_localize(None).normalize() - pd.Timedelta(days=1)
    escolhe = lambda desc: desc.startswith(("PRATE:surface", "TMAX:2 m above ground", "TMIN:2 m above ground"))
    fim_total = HOJE + pd.Timedelta(days=HORIZONTE + 2)
    tabelas = []
    for hh in (0, 6, 12, 18):
        ini = ontem + pd.Timedelta(hours=hh)
        horas = range(6, int((fim_total - ini) / pd.Timedelta(hours=1)) + 1, 6)
        def um(h):
            val = ini + pd.Timedelta(hours=h)
            url = (f"https://noaa-cfs-pds.s3.amazonaws.com/cfs.{ini:%Y%m%d}/{hh:02d}/6hrly_grib_01/"
                   f"flxf{val:%Y%m%d%H}.01.{ini:%Y%m%d%H}.grb2")
            msgs = noaa_arquivo(url, escolhe)
            out = []
            for m in msgs or []:
                v = nos_pontos(m, MUN)
                nome = m["nome"].lower()
                if nome == "prate":
                    out.append(("chuva", h - 6, h, v * 21600.0))     # kg/m2/s medio em 6 h -> mm
                elif nome.startswith("tmax") or nome == "mx2t6":
                    out.append(("tmax", h - 6, h, v))
                elif nome.startswith("tmin") or nome == "mn2t6":
                    out.append(("tmin", h - 6, h, v))
            return out
        res = paralelo(um, horas)
        regs = [r for x in res for r in x]
        if not regs:
            log("CFS", hh, "sem dados")
            continue
        df = diario(regs, ini, N)
        if not df.empty:
            tabelas.append(df)
        log("CFS rodada", hh, "ok", len(regs), "mensagens")
    if not tabelas:
        return None
    df = pd.concat(tabelas).groupby(["ponto", "data"], as_index=False).mean()
    return ontem, df


# ------------------------------------------------------------------ SEAS5 (arquivo mensal)
def seas5():
    p = os.path.join(SAIDA, "seas5_ultimo.parquet")
    if not os.path.exists(p):
        return None
    df = pd.read_parquet(p)
    rodada = df["rodada"].iloc[0]
    return rodada, df.drop(columns=[c for c in ("rodada", "versao") if c in df.columns])


# ------------------------------------------------------------------ consenso
PESOS = {  # (ate o dia do prazo): pesos por modelo; renormaliza entre os disponiveis
    10: {"IFS": .35, "AIFS": .25, "GEFS": .20, "GFS": .20},
    15: {"IFS": .30, "AIFS": .20, "GEFS": .30, "GFS": .20},
    35: {"GEFS": .50, "CFS": .25, "SEAS5": .25},
    999: {"CFS": .50, "SEAS5": .50},
}


def consenso(df):
    def pesos(lead):
        for lim, p in PESOS.items():
            if lead <= lim:
                return p
    df = df.copy()
    df["peso"] = [pesos(l).get(m, 0.0) for l, m in zip(df.lead_dias, df.modelo)]
    df = df[df.peso > 0]
    out = []
    for c in ("tmax", "tmin", "chuva"):
        ok = df[df[c].notna()]
        g = (ok[c] * ok.peso).groupby([ok.cod_ibge, ok.data, ok.lead_dias]).sum() / \
            ok.peso.groupby([ok.cod_ibge, ok.data, ok.lead_dias]).sum()
        out.append(g.rename(c))
    r = pd.concat(out, axis=1).reset_index()
    r["modelo"] = "CONSENSO"
    r["rodada"] = HOJE.date()
    for c in ("tmax", "tmin", "chuva"):
        r[c] = r[c].round(1).astype("float32")
    return r[["cod_ibge", "data", "modelo", "rodada", "lead_dias", "tmax", "tmin", "chuva"]]


# ------------------------------------------------------------------ grade (previsao por fazenda)
def salvar_grade():
    """1 linha por celula de 0,25 grau, com as series diarias em texto (dia 0 = hoje):
    GFS (0-15 dias) e SEAS5 controle/media (0-90 dias), como no painel por cidade."""
    if "regs" not in _GRADE_GFS:
        log("grade: sem GFS hoje; mantem a anterior"); return
    rod, regs = _GRADE_GFS["regs"]
    n, dias = len(GRADE), HORIZONTE + 1
    cols = {}

    def matriz(df, col):
        m = np.full((n, dias), np.nan)
        lead = (pd.to_datetime(df["data"]) - HOJE).dt.days.values
        ok = (lead >= 0) & (lead < dias)
        m[df["ponto"].values[ok], lead[ok]] = df[col].values[ok]
        return m

    g = diario(regs, rod, n)
    for c in ("tmax", "tmin", "chuva"):
        cols[f"gfs_{c}"] = para_texto(matriz(g, c)[:, :16])
    rod_s5 = ""
    p = os.path.join(SAIDA, "seas5_grade.parquet")
    if os.path.exists(p):
        s5 = pd.read_parquet(p)
        rod_s5 = str(s5["rodada"].iloc[0])
        pos = pd.Series(np.arange(n), index=GRADE.celula.values)
        s5["ponto"] = pos.reindex(s5["celula"]).values
        s5 = s5[s5["ponto"].notna()].assign(ponto=lambda x: x["ponto"].astype(int))
        ctrl, media = s5[s5.modelo == "SEAS5_CTRL"], s5[s5.modelo == "SEAS5"]
        for c in ("tmax", "tmin", "chuva"):
            cols[f"ctrl_{c}"] = para_texto(matriz(ctrl, c))
        cols["s5_chuva"] = para_texto(matriz(media, "chuva"))
    else:
        log("grade: sem SEAS5 na grade (rode o workflow SEAS5); vai so ate 15 dias")
        for c in ("ctrl_tmax", "ctrl_tmin", "ctrl_chuva", "s5_chuva"):
            cols[c] = [""] * n
    out = pd.DataFrame({"celula": GRADE.celula.values, "lat": GRADE.latitude.values, "lon": GRADE.longitude.values,
                        "alt_modelo": GRADE.alt_modelo.values, "data_ini": str(HOJE.date()),
                        "rodada_gfs": str(rod.date()), "rodada_seas5": rod_s5, **cols})
    out.to_parquet(os.path.join(SAIDA, "previsao_grade.parquet"), index=False, compression="zstd")
    log("grade salva:", len(out), "celulas")


# ------------------------------------------------------------------ principal
def main(modelos):
    partes = []
    for nome, func in [("IFS", lambda: ecmwf("ifs")), ("AIFS", lambda: ecmwf("aifs")), ("GFS", gfs),
                       ("GEFS", gefs), ("CFS", cfs), ("SEAS5", seas5)]:
        if nome not in modelos:
            continue
        log(nome, "inicio")
        try:
            r = func()
        except Exception as e:
            log(nome, "FALHOU:", repr(e)[:300])
            continue
        if r is None:
            log(nome, "sem dados")
            continue
        rodada, x = r
        if not isinstance(x, pd.DataFrame):
            x = diario(x, rodada, N)
        if x.empty:
            continue
        if "ponto" in x.columns:
            x = finalizar(x, MUN, nome, rodada, HOJE)
        else:  # SEAS5 ja vem por cod_ibge (media "SEAS5" e controle "SEAS5_CTRL")
            if "modelo" not in x.columns:
                x["modelo"] = nome
            x["rodada"] = pd.Timestamp(rodada).date()
            x["lead_dias"] = (pd.to_datetime(x["data"]) - HOJE).dt.days.astype("int16")
            x = x[["cod_ibge", "data", "modelo", "rodada", "lead_dias", "tmax", "tmin", "chuva"]]
        x = x[(x.lead_dias >= 0) & (x.lead_dias <= HORIZONTE)]
        log(nome, "ok", len(x), "linhas", x.data.min(), "->", x.data.max())
        partes.append(x)
    if not partes:
        sys.exit("nenhum modelo disponivel")
    df = pd.concat(partes, ignore_index=True)
    df = pd.concat([df, consenso(df)], ignore_index=True).sort_values(["cod_ibge", "modelo", "data"])
    df.to_parquet(os.path.join(SAIDA, "previsao_modelos.parquet"), index=False, compression="zstd")
    df.to_parquet(os.path.join(SAIDA, f"previsao_{HOJE:%Y%m%d}.parquet"), index=False, compression="zstd")
    log("salvo", len(df), "linhas;", df.groupby("modelo").size().to_dict())
    try:
        salvar_grade()
    except Exception as e:
        log("grade FALHOU:", repr(e)[:300])


if __name__ == "__main__":
    main(sys.argv[1:] or ["IFS", "AIFS", "GFS", "GEFS", "CFS", "SEAS5"])
