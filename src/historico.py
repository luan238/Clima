"""Historico observado diario por municipio: chuva (CPTEC MERGE) e maxima/minima (CPTEC SAMeT).

Uso:
  python historico.py 2015          -> saida/historico_2015.parquet (ano inteiro)
  python historico.py recente [dias] -> atualiza os ultimos N dias (padrao 20) nos arquivos do ano em saida/
"""
import os, sys, tempfile
import numpy as np, pandas as pd, h5py
from comum import municipios, baixar, paralelo, mensagens_grib, nos_pontos, log, SAIDA

MUN = municipios()
FTP = "https://ftp.cptec.inpe.br/modelos/tempo"


def merge(d):
    b = baixar(f"{FTP}/MERGE/GPM/DAILY/{d:%Y/%m}/MERGE_CPTEC_{d:%Y%m%d}.grib2")
    if b is None:
        return None
    m = mensagens_grib(b)[0]
    return nos_pontos(m, MUN, modo="vizinho")


def samet(d, var):
    b = baixar(f"{FTP}/SAMeT/DAILY/{var}/{d:%Y/%m}/SAMeT_CPTEC_{var}_{d:%Y%m%d}.nc")
    if b is None:
        return None
    with tempfile.NamedTemporaryFile(suffix=".nc") as f:
        f.write(b); f.flush()
        with h5py.File(f.name, "r") as h:
            v = h[var.lower()][0].astype(np.float32)
            lat = h["lat"][:].astype(float); lon = h["lon"][:].astype(float)
    v[(v < -100) | (v > 70)] = np.nan
    return nos_pontos(dict(lats=lat, lons=lon, valores=v), MUN, modo="vizinho")


def um_dia(d):
    try:
        ch, tx, tn = merge(d), samet(d, "TMAX"), samet(d, "TMIN")
    except Exception as e:
        log(d.date(), "erro", repr(e)[:150]); return None
    if ch is None and tx is None and tn is None:
        return None
    vazio = np.full(len(MUN), np.nan, np.float32)
    return pd.DataFrame({"cod_ibge": MUN.codigo_ibge.values.astype("int32"), "data": d.date(),
                         "tmax": tx if tx is not None else vazio, "tmin": tn if tn is not None else vazio,
                         "chuva": ch if ch is not None else vazio})


def coletar(dias):
    res = paralelo(um_dia, list(dias), n=8)
    res = [r for r in res if r is not None]
    if not res:
        return pd.DataFrame()
    df = pd.concat(res, ignore_index=True)
    for c in ("tmax", "tmin", "chuva"):
        df[c] = df[c].astype("float64").round(1).astype("float32")
    return df


def salvar(df, ano):
    p = os.path.join(SAIDA, f"historico_{ano}.parquet")
    if os.path.exists(p):
        velho = pd.read_parquet(p)
        df = pd.concat([velho, df]).drop_duplicates(["cod_ibge", "data"], keep="last")
    df = df.sort_values(["cod_ibge", "data"])
    df.to_parquet(p, index=False, compression="zstd")
    log("salvo", p, len(df), "linhas", df.data.min(), "->", df.data.max())


if __name__ == "__main__":
    ontem = pd.Timestamp.now("UTC").tz_localize(None).normalize() - pd.Timedelta(days=1)
    arg = sys.argv[1] if len(sys.argv) > 1 else "recente"
    if arg == "recente":
        n = int(sys.argv[2]) if len(sys.argv) > 2 else 20
        dias = pd.date_range(ontem - pd.Timedelta(days=n - 1), ontem)
    else:
        ano = int(arg)
        dias = pd.date_range(f"{ano}-01-01", min(pd.Timestamp(f"{ano}-12-31"), ontem))
    log("coletando", len(dias), "dias")
    df = coletar(dias)
    if df.empty:
        sys.exit("sem dados")
    for ano, parte in df.groupby(pd.to_datetime(df.data).dt.year):
        salvar(parte, ano)
