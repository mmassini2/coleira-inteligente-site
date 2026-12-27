"""Vacas de exemplo, com dados INVENTADOS, para mostrar o site.

Nada daqui e gravado no banco real: fica na memoria enquanto o site roda.
"""

import math
import random
import time

DIAS = 7
PASSO = 60      # uma leitura por minuto

VACAS = [
    # coleira, nome, brinco, raca, bateria inicial,
    # minutos sem enviar dados
    ("demo01", "Mimosa (exemplo)", "0101", "Girolando", 100, 0),
    ("demo02", "Estrela (exemplo)", "0102", "Holandesa", 62, 0),
    ("demo03", "Pintada (exemplo)", "0103", "Jersey", 90, 190),
]


def sortear_comportamento(sorteio, hora):
    """Pasto de manha cedo e no fim da tarde; descanso a noite."""

    if 5 <= hora < 9 or 15 <= hora < 19:
        pesos = (62, 14, 14, 10)
    elif 9 <= hora < 15:
        pesos = (25, 52, 11, 12)
    else:
        pesos = (6, 84, 3, 7)

    return sorteio.choices(
        ("Grazing", "Resting", "Walking", "Miscellaneous behaviors"), pesos
    )[0]


def criar_demonstracao(banco, agora=None):

    agora = agora or time.time()

    banco.demonstracao = True
    banco.segundos_por_janela = PASSO
    banco.agora = lambda: agora     # os exemplos param neste instante

    sorteio = random.Random(12)
    sensores, comportamentos = [], []

    for coleira, nome, brinco, raca, bateria, parada in VACAS:

        banco.salvar_vaca(coleira, {
            "nome": nome, "brinco": brinco, "raca": raca,
            "observacoes": "Vaca de exemplo, com dados inventados.",
        })

        norte = sorteio.uniform(-80, 80)
        leste = sorteio.uniform(-80, 80)
        rumo = sorteio.uniform(0, 6.28)
        comportamento, restam = "Resting", 0
        fim = agora - 3 - parada * 60
        total = DIAS * 86400 // PASSO

        for i in range(total):

            t = fim - (total - 1 - i) * PASSO
            local = time.localtime(t)
            hora = local.tm_hour + local.tm_min / 60

            if restam <= 0:
                comportamento = sortear_comportamento(sorteio, hora)
                restam = sorteio.randint(6, 45)
            restam -= 1

            # Metros andados no minuto; perto da cerca, a vaca volta
            passo = {"Walking": 14, "Grazing": 4}.get(comportamento, 0)
            rumo += sorteio.gauss(0, 0.5)
            if math.hypot(norte, leste) > 160:
                rumo = math.atan2(-leste, -norte)
            norte += passo * math.cos(rumo)
            leste += passo * math.sin(rumo)

            sol = max(0, math.sin((hora - 6) / 12 * math.pi))
            carga = max(3, bateria - 48 * i / total)

            sensores.append((
                coleira, t,
                19 + 10 * max(0, math.sin((hora - 8) / 14 * math.pi))
                + sorteio.gauss(0, 0.2),
                82 - 34 * sol + sorteio.gauss(0, 0.6),
                max(0, 9000 * sol + sorteio.gauss(0, 250) * sol),
                1, -22.2400 + norte / 110574,
                -45.7200 + leste / (111320 * math.cos(math.radians(22.24))),
                sorteio.randint(7, 11), carga, 3.3 + 0.9 * carga / 100,
            ))
            comportamentos.append((
                coleira, t, i, int(sorteio.random() < 0.02), 1, 0,
                comportamento, 0.8,
            ))

    with banco.trava, banco.conexao:

        banco.conexao.executemany(
            "INSERT INTO sensores (coleira, horario, temperatura, umidade, "
            "luminosidade, gps_fix, latitude, longitude, satelites, bateria, "
            "tensao_bateria) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            sensores,
        )
        banco.conexao.executemany(
            "INSERT INTO comportamento (coleira, horario, janela, perdidas, "
            "calibrado, estouros, comportamento, probabilidade) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)", comportamentos,
        )

    return banco
