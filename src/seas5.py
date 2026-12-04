"""Previsao sazonal ECMWF SEAS5 (media dos 51 membros), diaria por municipio.
Roda 1x por mes (dia 6). Precisa do token da CDS na variavel de ambiente CDSAPI_KEY
e de aceitar a licenca do conjunto 'seasonal-original-single-levels' no site da CDS.
Saida: saida/seas5_ultimo.parquet (cod_ibge, data, tmax, tmin, chuva, rodada)
"""
import os, sys, tempfile
from collections import defaultdict
import numpy as np, pandas as pd
from comum import municipios, iter_grib, nos_pontos, diario, finalizar, log, SAIDA, CAIXA

MUN = municipios()
DIAS = 130          # cobre hoje + 90 dias mesmo no fim do mes


def baixar_seas5(ano, mes, alvo):
    import cdsapi
    c = cdsapi.Client(url=os.environ.get("CDSAPI_URL", "https://cds.climate.copernicus.eu/api"),
                      key=os.environ["CDSAPI_KEY"])
    c.retrieve("seasonal-original-single-levels", {
        "originating_centre": "ecmwf", "system": "51",
        "variable": ["maximum_2m_temperature_in_the_last_24_hours",
                     "minimum_2m_temperature_in_the_last_24_hours", "total_precipitation"],
        "year": [str(ano)], "month": [f"{mes:02d}"], "day": ["01"],
        "leadtime_hour": [str(h) for h in range(24, 24 * DIAS + 1, 24)],
        "area": [CAIXA["lat_max"], CAIXA["lon_min"], CAIXA["lat_min"], CAIXA["lon_max"]],
        "data_format": "grib"}, alvo)


def main():
    hoje = pd.Timestamp.now("UTC").tz_localize(None).normalize()
    inicio = hoje.replace(day=1)
    with tempfile.TemporaryDirectory() as tmp:
        alvo = os.path.join(tmp, "seas5.grib")
        for rodada in (inicio, (inicio - pd.Timedelta(days=1)).replace(day=1)):
            try:
                log("pedindo SEAS5", rodada.date()); baixar_seas5(rodada.year, rodada.month, alvo); break
            except Exception as e:
                log("indisponivel:", str(e)[:200])
        else:
            sys.exit("SEAS5 indisponivel")
        soma, cont = defaultdict(float), defaultdict(int)
        for m in iter_grib(alvo):
            k = (m["nome"], m["ini_h"], m["fim_h"])
            soma[k] = soma[k] + nos_pontos(m, MUN)
            cont[k] += 1
    regs, acum = [], {}
    for (nome, ini, fim), s in soma.items():
        v = s / cont[(nome, ini, fim)]
        if nome in ("mx2t24", "tmax"):
            regs.append(("tmax", fim - 24, fim, v))
        elif nome in ("mn2t24", "tmin"):
            regs.append(("tmin", fim - 24, fim, v))
        elif nome == "tp":
            acum[fim] = v * 1000.0  # SEAS5: m
    p = sorted(acum)
    if p and p[0] != 0:
        acum[0] = np.zeros(len(MUN)); p = [0] + p
    for a, b in zip(p[:-1], p[1:]):
        regs.append(("chuva", a, b, acum[b] - acum[a]))
    df = finalizar(diario(regs, rodada, len(MUN)), MUN)
    df["rodada"] = rodada.date()
    df.to_parquet(os.path.join(SAIDA, "seas5_ultimo.parquet"), index=False, compression="zstd")
    log("SEAS5 salvo", len(df), "linhas", df.data.min(), "->", df.data.max())


if __name__ == "__main__":
    main()
