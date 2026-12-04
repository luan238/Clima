#!/usr/bin/env bash
# publicar.sh <tag> <titulo> <arquivos...>  -> cria o Release (se faltar) e envia/substitui os arquivos
set -euo pipefail
tag="$1"; titulo="$2"; shift 2
gh release view "$tag" >/dev/null 2>&1 || \
  gh release create "$tag" --title "$titulo" --notes "Arquivos gerados automaticamente pelo GitHub Actions." --latest=false
gh release upload "$tag" "$@" --clobber
