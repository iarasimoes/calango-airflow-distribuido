#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ -e .env ]]; then
  echo 'Arquivo .env ja existe; nao vou sobrescrever as senhas.'
else
  cp .env.example .env
  python3 - <<'PY2'
from pathlib import Path
import base64, secrets
path=Path('.env')
text=path.read_text()
for key in ('META', 'ANALYTICS', 'ADMIN'):
    text=text.replace('ALTERAR_'+key, secrets.token_hex(16))
text=text.replace('ALTERAR_FERNET', base64.urlsafe_b64encode(secrets.token_bytes(32)).decode('ascii'))
text=text.replace('ALTERAR_WEBSERVER', secrets.token_hex(32))
path.write_text(text)
PY2
  chmod 600 .env
  echo 'Arquivo .env gerado com senhas aleatorias.'
fi
mkdir -p logs docs/screenshots
if [[ $(id -u) -eq 0 ]]; then
  chown -R 50000:0 logs
  chmod -R u+rwX,g+rwX logs
else
  echo 'Execute sudo chown -R 50000:0 logs caso ocorram erros de permissao.'
fi
