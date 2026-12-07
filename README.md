# clima — base diária de clima para o Gaio

Gera todo dia, de graça e só com dados brutos oficiais, a **previsão até 90 dias por modelo** e o **observado desde 2010** para os **5.571 municípios** (5.570 + DF): máxima, mínima e chuva diária (dia de 00h a 24h de Brasília).

## Arquivos (aba *Releases*)
| Release | Arquivo | Conteúdo | Tamanho |
|---|---|---|---|
| `previsao` | `previsao_modelos.parquet` | cod_ibge, data, modelo, rodada, lead_dias, tmax, tmin, chuva | ~10 MB |
| `historico` | `historico_AAAA.parquet` (2010…) | cod_ibge, data, tmax, tmin, chuva | ~6 MB/ano |
| `arquivo-AAAA-MM` | `previsao_AAAAMMDD.parquet` | cópia de cada dia (para medir erro e corrigir viés) | ~10 MB/dia |
| `seas5` | `seas5_ultimo.parquet` | SEAS5 do mês (usado pela previsão) | — |

## Fontes
| Modelo | Origem | Resolução | Alcance |
|---|---|---|---|
| IFS / AIFS | ECMWF dados abertos (CC BY 4.0) | 0,25° | 15 dias |
| GFS | NOAA (AWS `noaa-gfs-bdp-pds`) | 0,25° | 16 dias |
| GEFS (média) | NOAA (AWS `noaa-gefs-pds`) | 0,5° | 35 dias |
| CFSv2 (4 rodadas) | NOAA (AWS `noaa-cfs-pds`) | ~1° | 90 dias |
| SEAS5 (51 membros) | Copernicus CDS | 1° | 90 dias |
| CONSENSO | média ponderada por prazo (`PESOS` em `src/previsao.py`) | — | 90 dias |
| Observado | CPTEC/INPE: MERGE (chuva) e SAMeT (máx./mín.) | 10 km / 5 km | desde 2010 |

## Rotinas (aba *Actions*)
- **Previsao diaria** — 06:17 de Brasília; também atualiza os últimos 20 dias do histórico.
- **Historico (carga inicial)** — rodar uma vez à mão (*Run workflow*), padrão 2010–2026.
- **SEAS5 mensal** — confere a cada 8 h (envia o pedido à CDS e baixa quando a fila liberar); precisa do secret `CDSAPI_KEY`.

## Configuração (uma vez)
1. *Settings → Secrets and variables → Actions → New repository secret*: `CDSAPI_KEY` = seu token da CDS.
   Aceite também a licença do conjunto *seasonal-original-single-levels* no site da CDS.
2. *Actions*: rode **Historico (carga inicial)**, depois **SEAS5 mensal**, depois **Previsao diaria**.
3. Gaio: script `gaio/puxar_clima.py` com um *fine-grained token* do GitHub (só este repo, *Contents: Read*).
