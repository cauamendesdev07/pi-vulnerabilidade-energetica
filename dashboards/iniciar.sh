#!/usr/bin/env bash
# Prepara o Superset: metadados, usuário administrador e dashboards de export/.
# Os dashboards só são importados na primeira vez (para não apagar edições feitas na tela).
# Para importar de novo: docker compose run --rm -e REIMPORTAR=1 init
set -euo pipefail

[ -f /dados/pi6.duckdb ] || { echo "ERRO: pi6.duckdb não encontrado em PI6_PROCESSADO."; exit 1; }

superset db upgrade
superset fab create-admin --username "${SUPERSET_ADMIN_USER:-admin}" --password "${SUPERSET_ADMIN_PASSWORD:?defina SUPERSET_ADMIN_PASSWORD em dashboards/.env}" \
  --firstname PI6 --lastname Admin --email admin@pi6.local
superset init

MARCA=/app/superset_home/.pi6_importado
if [ -f /app/export/metadata.yaml ] && { [ ! -f "$MARCA" ] || [ "${REIMPORTAR:-0}" = "1" ]; }; then
  python - <<'PY'
import zipfile
from pathlib import Path
raiz = Path("/app/export")
with zipfile.ZipFile("/tmp/pi6.zip", "w") as z:
    for p in sorted(raiz.rglob("*.yaml")):
        z.write(p, f"pi6/{p.relative_to(raiz).as_posix()}")
PY
  superset import-dashboards -p /tmp/pi6.zip -u "${SUPERSET_ADMIN_USER:-admin}"
  touch "$MARCA"
fi
echo "Pronto."
