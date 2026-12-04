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


VARS = ["maximum_2m_temperature_in_the_last_24_hours", "minimum_2m_temperature_in_the_last_24_hours",
        "total_precipitation"]


def baixar_seas5(ano, mes, pasta):
    """Um pedido por variavel (pedidos menores passam melhor pelos limites da CDS)."""
    import cdsapi
    c = cdsapi.Client(url=os.environ.get("CDSAPI_URL", "https://cds.climate.copernicus.eu/api"),
                      key=os.environ["CDSAPI_KEY"], timeout=300, retry_max=15, sleep_max=60)
    arquivos = []
    for i, var in enumerate(VARS):
        alvo = os.path.join(pasta, f"seas5_{i}.grib")
        log("pedindo", var)
        c.retrieve("seasonal-original-single-levels", {
            "originating_centre": "ecmwf", "system": "51", "variable": [var],
            "year": [str(ano)], "month": [f"{mes:02d}"], "day": ["01"],
            "leadtime_hour": [str(h) for h in range(24, 24 * DIAS + 1, 24)],
            "area": [CAIXA["lat_max"], CAIXA["lon_min"], CAIXA["lat_min"], CAIXA["lon_max"]],
            "data_format": "grib"}, alvo)
        arquivos.append(alvo)
    return arquivos


def main():
    hoje = pd.Timestamp.now("UTC").tz_localize(None).normalize()
    inicio = hoje.replace(day=1)
    with tempfile.TemporaryDirectory() as tmp:
        anterior = (inicio - pd.Timedelta(days=1)).replace(day=1)
        rodadas = (inicio, anterior) if hoje.day >= 6 else (anterior,)   # o SEAS5 do mes sai no dia 5
        for rodada in rodadas:
            try:
                log("pedindo SEAS5", rodada.date()); arquivos = baixar_seas5(rodada.year, rodada.month, tmp); break
            except Exception as e:
                log("indisponivel:", str(e)[:200])
        else:
            sys.exit("SEAS5 indisponivel")
        soma, cont = defaultdict(float), defaultdict(int)
        for m in (m for a in arquivos for m in iter_grib(a)):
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
