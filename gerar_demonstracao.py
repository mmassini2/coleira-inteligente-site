"""Gera docs/index.html: a demonstracao em um arquivo so, com dados inventados.

E a pagina publicada no GitHub Pages.
"""

import os

from datetime import datetime

from demonstracao import criar_demonstracao
from servidor import PASTA_SITE, Banco, montar_painel

# Fim de tarde, quando as vacas do exemplo estao mais ativas
agora = datetime.now().replace(hour=16, minute=30, second=0, microsecond=0)

destino = os.path.join(PASTA_SITE, "docs", "index.html")

with open(destino, "wb") as f:
    f.write(montar_painel(
        criar_demonstracao(Banco(":memory:"), agora.timestamp()), None, True
    ))

print("Gravado:", destino)
