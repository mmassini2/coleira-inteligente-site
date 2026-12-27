"""Site da coleira.

Recebe os dados por MQTT, guarda o historico em dados/coleira.db e mostra
o dashboard em http://localhost:8000

Cada vaca usa uma coleira. As leituras guardam o codigo da coleira, por
exemplo "coleira01".

Como usar:
    python servidor.py

Sem um servidor MQTT configurado (veja configuracao.py), abre a
demonstracao, com vacas e dados inventados.
"""

import argparse
import csv
import io
import json
import math
import os
import re
import socket
import sqlite3
import struct
import threading
import time
import uuid
import webbrowser

from datetime import date, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

import paho.mqtt.client as mqtt

from configuracao import ler_configuracao, preparar_mqtt


# =========================================================
# CONFIGURACAO
# =========================================================

# O servidor MQTT e a senha ficam em variaveis de ambiente (configuracao.py)
MQTT_TOPICO = "rebanho/#"

# O site avisa aqui que esta aberto ("1") ou fechado ("0"). Enquanto esta
# fechado, o gateway guarda os pacotes e os envia depois.
TOPICO_SITE = "rebanho/site"

# A primeira coleira publica direto em rebanho/temp, rebanho/hum...
# As demais devem publicar em rebanho/coleira02/temp, rebanho/coleira02/ia...
COLEIRA_PADRAO = "coleira01"

# fim do topico -> coluna no banco
CAMPOS = {
    "temp": "temperatura",
    "hum": "umidade",
    "lux": "luminosidade",
    "acc_x": "acc_x",
    "acc_y": "acc_y",
    "acc_z": "acc_z",
    "gyro_x": "gyro_x",
    "gyro_y": "gyro_y",
    "gyro_z": "gyro_z",
    "gps_fix": "gps_fix",
    "latitude": "latitude",
    "longitude": "longitude",
    "satelites": "satelites",
    "bateria": "bateria",
    "tensao_bateria": "tensao_bateria",
}
COLUNAS = list(CAMPOS.values())

# Fora destas faixas nao e medida. A coleira manda -1 quando o sensor de
# bateria ou o de luz nao responde, e o broker publico pode trazer lixo.
FAIXAS = {
    "temperatura": (-40, 85),
    "umidade": (0, 100),
    "luminosidade": (0, 150000),
    "bateria": (0, 120),
    "tensao_bateria": (0, 10),
}

# A mediana do modulo da aceleracao fica perto de 9,8 m/s2 (a gravidade),
# com a vaca parada ou andando. Longe disso, o acelerometro esta com
# problema e a classificacao da IA nao vale.
MEDIANA_NORMAL = (6, 14)
INDICE_MEDIANA = 4      # acc_mag_p50 na lista de caracteristicas

# Sensores com grafico no site
GRAFICOS = ["temperatura", "umidade", "luminosidade", "tensao_bateria"]
DADOS_DA_VACA = ["nome", "brinco", "raca", "observacoes"]

SEGUNDOS_POR_JANELA = 5     # 50 amostras a 10 Hz
PONTOS_POR_GRAFICO = 300
PONTOS_NO_MAPA = 500
REGISTROS_NA_LISTA = 40
COPIAS_GUARDADAS = 7

PASTA_SITE = os.path.dirname(os.path.abspath(__file__))
# O modelo treinado nao acompanha este repositorio
PASTA_IA = os.path.join(PASTA_SITE, "modelo")
ARQUIVO_PAGINA = os.path.join(PASTA_SITE, "pagina.html")
BANCO_PADRAO = os.path.join(PASTA_SITE, "dados", "coleira.db")

# Linha da pagina que recebe os dados no arquivo para enviar
MARCA_DO_PAINEL = "const PAINEL_SALVO = null;"

# Posicao aproveitavel: GPS com sinal e coordenadas possiveis.
# (0, 0) e o valor que aparece quando o GPS ainda nao tem sinal.
POSICAO_VALIDA = """
    gps_fix = 1
    AND latitude BETWEEN -90 AND 90
    AND longitude BETWEEN -180 AND 180
    AND NOT (latitude = 0 AND longitude = 0)
"""


# =========================================================
# BANCO DE DADOS (horarios em segundos desde 1970)
# =========================================================

class Banco:

    segundos_por_janela = SEGUNDOS_POR_JANELA
    demonstracao = False

    def __init__(self, caminho):

        if caminho != ":memory:":
            os.makedirs(
                os.path.dirname(os.path.abspath(caminho)), exist_ok=True
            )

        self.caminho = caminho
        self.trava = threading.Lock()
        self.conexao = sqlite3.connect(caminho, check_same_thread=False)
        self.conexao.row_factory = sqlite3.Row

        colunas = ", ".join(f"{c} REAL" for c in COLUNAS)

        with self.trava, self.conexao:
            self.conexao.execute(
                f"CREATE TABLE IF NOT EXISTS sensores "
                f"(horario REAL NOT NULL, {colunas})"
            )
            self.conexao.execute(
                "CREATE TABLE IF NOT EXISTS comportamento ("
                "horario REAL NOT NULL, janela INTEGER, perdidas INTEGER, "
                "calibrado INTEGER, estouros INTEGER, comportamento TEXT, "
                "probabilidade REAL, caracteristicas TEXT)"
            )
            self.conexao.execute(
                "CREATE TABLE IF NOT EXISTS vacas ("
                "coleira TEXT PRIMARY KEY, nome TEXT NOT NULL, "
                "brinco TEXT NOT NULL DEFAULT '', "
                "raca TEXT NOT NULL DEFAULT '', "
                "observacoes TEXT NOT NULL DEFAULT '')"
            )

            for tabela in ("sensores", "comportamento"):

                colunas = [linha["name"] for linha in self.conexao.execute(
                    f"PRAGMA table_info({tabela})"
                )]

                # Bancos da primeira versao nao tinham o codigo da coleira:
                # tudo o que esta gravado neles veio da coleira 01.
                if "coleira" not in colunas:
                    self.conexao.execute(
                        f"ALTER TABLE {tabela} ADD COLUMN coleira TEXT "
                        f"NOT NULL DEFAULT '{COLEIRA_PADRAO}'"
                    )
                    self.conexao.execute(
                        f"DROP INDEX IF EXISTS {tabela}_horario"
                    )

                self.conexao.execute(
                    f"CREATE INDEX IF NOT EXISTS {tabela}_coleira_horario "
                    f"ON {tabela} (coleira, horario)"
                )

            # As consultas usam estas visoes. As tabelas guardam o que chegou,
            # sem alteracao; as visoes escondem o que nao e medida.
            colunas = ", ".join(
                f"CASE WHEN {c} BETWEEN {FAIXAS[c][0]} AND {FAIXAS[c][1]} "
                f"THEN {c} END AS {c}" if c in FAIXAS else c
                for c in COLUNAS
            )
            self.conexao.execute(
                f"CREATE TEMP VIEW leituras AS "
                f"SELECT horario, coleira, {colunas} FROM sensores"
            )

            mediana = f"json_extract(caracteristicas, '$[{INDICE_MEDIANA}]')"
            self.conexao.execute(
                f"CREATE TEMP VIEW classificacoes AS "
                f"SELECT *, {mediana} AS aceleracao, "
                f"COALESCE({mediana} NOT BETWEEN {MEDIANA_NORMAL[0]} "
                f"AND {MEDIANA_NORMAL[1]}, 0) AS acelerometro_suspeito "
                f"FROM comportamento"
            )

    def copiar(self):
        """Guarda uma copia do banco por dia, na pasta "copias"."""

        pasta = os.path.join(
            os.path.dirname(os.path.abspath(self.caminho)), "copias"
        )
        destino = os.path.join(pasta, f"coleira_{date.today()}.db")

        if os.path.exists(destino):
            return

        os.makedirs(pasta, exist_ok=True)

        # So recebe o nome final depois de completa
        provisoria = destino + ".incompleta"
        copia = sqlite3.connect(provisoria)

        try:
            with self.trava:
                self.conexao.backup(copia)
        finally:
            copia.close()

        os.replace(provisoria, destino)

        copias = sorted(
            nome for nome in os.listdir(pasta)
            if re.fullmatch(r"coleira_\d{4}-\d\d-\d\d\.db", nome)
        )

        for nome in copias[:-COPIAS_GUARDADAS]:
            os.remove(os.path.join(pasta, nome))

    def copiar_todo_dia(self):

        while True:

            try:
                self.copiar()
            except (OSError, sqlite3.Error) as erro:
                print(f"Copia de seguranca nao gravada: {erro}")

            time.sleep(3600)

    def gravar(self, tabela, valores):

        nomes = ", ".join(valores)
        marcas = ", ".join("?" for _ in valores)

        with self.trava, self.conexao:
            self.conexao.execute(
                f"INSERT INTO {tabela} ({nomes}) VALUES ({marcas})",
                list(valores.values()),
            )

    def agora(self):

        return time.time()

    def salvar_vaca(self, coleira, dados):

        nomes = ", ".join(DADOS_DA_VACA)
        mudancas = ", ".join(f"{n} = excluded.{n}" for n in DADOS_DA_VACA)

        with self.trava, self.conexao:
            self.conexao.execute(
                f"INSERT INTO vacas (coleira, {nomes}) VALUES (?, ?, ?, ?, ?) "
                f"ON CONFLICT (coleira) DO UPDATE SET {mudancas}",
                [coleira] + [dados[n] for n in DADOS_DA_VACA],
            )

    def remover_vaca(self, coleira):
        """So remove quem nunca enviou dados, para nao perder historico."""

        with self.trava, self.conexao:
            return self.conexao.execute(
                "DELETE FROM vacas WHERE coleira = ? "
                "AND NOT EXISTS (SELECT 1 FROM sensores WHERE coleira = ?) "
                "AND NOT EXISTS (SELECT 1 FROM comportamento "
                "WHERE coleira = ?)", [coleira] * 3,
            ).rowcount > 0

    def coleiras(self):

        return {v["coleira"] for v in self.buscar("SELECT coleira FROM vacas")}

    def buscar(self, sql, parametros=()):

        with self.trava:
            linhas = self.conexao.execute(sql, parametros).fetchall()

        return [dict(linha) for linha in linhas]


# =========================================================
# INTELIGENCIA ARTIFICIAL
# =========================================================

class Classificador:

    def __init__(self):

        self.modelo = None
        self.entradas = []

        try:

            import joblib
            import pandas
            import sklearn

            caminho = os.path.join(PASTA_IA, "modelo_coleira_18.json")

            with open(caminho, encoding="utf-8") as f:
                informacoes = json.load(f)

            if sklearn.__version__ != informacoes["versao_scikit_learn"]:
                print(
                    "AVISO: o modelo foi treinado com scikit-learn "
                    f"{informacoes['versao_scikit_learn']}, mas o instalado "
                    f"e {sklearn.__version__}"
                )

            self.pandas = pandas
            self.entradas = informacoes["entradas"]
            self.modelo = joblib.load(
                os.path.join(PASTA_IA, "modelo_coleira_18.pkl")
            )
            print("Modelo de IA carregado")

        except Exception as erro:

            # Sem o modelo, o site segue mostrando os sensores
            print(f"IA DESATIVADA: {erro}")

    def classificar(self, x):

        probabilidades = self.modelo.predict_proba(
            self.pandas.DataFrame([x], columns=self.entradas)
        )[0]
        indice = probabilidades.argmax()

        return str(self.modelo.classes_[indice]), float(probabilidades[indice])


# =========================================================
# RECEPCAO DOS DADOS
# =========================================================

def medir_relogio():
    """Quantos segundos o relogio deste computador esta atrasado.

    Pergunta a hora certa pela internet (protocolo SNTP).
    """

    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as conexao:

        conexao.settimeout(2)
        inicio = time.time()
        conexao.sendto(b"\x1b" + 47 * b"\0", ("time.google.com", 123))
        resposta = conexao.recv(48)

    segundos, fracao = struct.unpack("!II", resposta[40:48])

    # O SNTP conta desde 1900, e o computador, desde 1970
    certa = segundos - 2208988800 + fracao / 2 ** 32

    return certa - (inicio + time.time()) / 2


class Receptor:
    """Junta os valores de cada envio da coleira em uma linha do banco."""

    # O envio chega em varias mensagens seguidas, a cada 5 s ou mais.
    # Depois deste silencio, consideramos que ele terminou.
    SILENCIO = 2

    def __init__(self, banco, ia, avisar=True):

        self.banco = banco
        self.ia = ia
        self.avisar = avisar
        self.conectado = False
        self.trava = threading.Lock()

        # Cada coleira tem o seu envio em andamento
        self.envios = {}
        self.ultima_mensagem = {}

        self.atraso_do_relogio = 0
        self.proxima_medida = 0

        # Identificador unico: o broker derruba quem repete o de outro
        # programa.
        self.cliente = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2,
            client_id=f"site_{uuid.uuid4().hex[:16]}",
        )
        self.cliente.on_connect = self.ao_conectar
        self.cliente.on_disconnect = self.ao_desconectar
        self.cliente.on_message = self.ao_receber

    def iniciar(self):

        servidor, porta = preparar_mqtt(self.cliente, ler_configuracao())

        # Se o computador desligar de repente, o servidor MQTT avisa por nos
        if self.avisar:
            self.cliente.will_set(TOPICO_SITE, "0", qos=1, retain=True)

        # Tenta de novo sozinho se a internet cair
        self.cliente.connect_async(servidor, porta, 30)
        self.cliente.loop_start()
        threading.Thread(target=self.vigiar_silencio, daemon=True).start()

    def parar(self):

        avisar, self.avisar = self.avisar, False

        if avisar and self.conectado:
            self.cliente.publish(
                TOPICO_SITE, "0", qos=1, retain=True
            ).wait_for_publish(3)

        self.cliente.disconnect()

    def ao_conectar(self, cliente, dados, flags, codigo, propriedades=None):

        if codigo == 0:
            self.conectado = True
            cliente.subscribe(MQTT_TOPICO, qos=1)

            if self.avisar:
                cliente.publish(TOPICO_SITE, "1", qos=1, retain=True)

            print("Conectado ao broker MQTT. Aguardando dados da coleira...")
        else:
            print(f"Erro ao conectar no broker MQTT: {codigo}")

    def ao_desconectar(self, cliente, dados, flags, codigo, propriedades=None):

        self.conectado = False
        print("Conexao com o broker MQTT perdida. Tentando de novo...")

    def ao_receber(self, cliente, dados, mensagem):

        # Um erro em uma mensagem nao pode parar as proximas
        try:
            self.tratar(mensagem.topic, mensagem.payload)
        except Exception as erro:
            print(f"Mensagem ignorada ({mensagem.topic}): {erro}")

    def tratar(self, topico, conteudo):

        partes = topico.split("/")[1:]
        coleira = partes.pop(0) if len(partes) == 2 else COLEIRA_PADRAO

        # So aceita coleiras cadastradas no site
        if len(partes) != 1 or coleira not in self.banco.coleiras():
            return

        texto = conteudo.decode("utf-8").strip()

        if partes[0] == "atrasado":
            self.tratar_atrasado(coleira, json.loads(texto))
            return

        if partes[0] == "ia":
            self.tratar_ia(coleira, json.loads(texto))
            return

        if partes[0] not in CAMPOS:
            return

        coluna = CAMPOS[partes[0]]
        valor = float(texto)

        if not self.medida_valida(coluna, valor):
            return

        with self.trava:

            # Um valor repetido indica que outro envio comecou
            if coluna in self.envios.get(coleira, {}):
                self.gravar_envio(coleira)

            envio = self.envios.setdefault(
                coleira, {"horario": time.time(), "coleira": coleira}
            )
            envio[coluna] = valor
            self.ultima_mensagem[coleira] = time.monotonic()

    @staticmethod
    def medida_valida(coluna, valor):

        minimo, maximo = FAIXAS.get(coluna, (-math.inf, math.inf))

        return math.isfinite(valor) and minimo <= valor <= maximo

    def conferir_relogio(self):

        if time.monotonic() >= self.proxima_medida:

            self.proxima_medida = time.monotonic() + 60

            try:
                self.atraso_do_relogio = medir_relogio()
            except (OSError, struct.error) as erro:
                print(f"Hora da internet indisponivel: {erro}")

            if abs(self.atraso_do_relogio) > 5:
                print(f"AVISO: o relogio do computador esta "
                      f"{abs(self.atraso_do_relogio):.0f} s "
                      f"{'atrasado' if self.atraso_do_relogio > 0 else 'adiantado'}"
                      f". Sincronize-o nas configuracoes de data e hora.")

        return self.atraso_do_relogio

    def tratar_atrasado(self, coleira, pacote):
        """Pacote que o gateway guardou, com o horario em que chegou a ele."""

        # O gateway usa a hora da internet, e o resto do site, a deste
        # computador. Sem este ajuste, os pacotes ficariam fora de ordem.
        horario = float(pacote["t"]) - self.conferir_relogio()

        if not 1.6e9 < horario < time.time() + 60:
            raise ValueError("horario invalido")

        if "x" in pacote:
            self.tratar_ia(coleira, pacote, horario)
            return

        envio = {
            CAMPOS[nome]: float(valor) for nome, valor in pacote.items()
            if nome in CAMPOS
            and self.medida_valida(CAMPOS[nome], float(valor))
        }

        # O mesmo envio pode ter chegado na hora, ou vir duas vezes se o
        # gateway reiniciar. Os envios tem 5 segundos ou mais entre si.
        if envio and not self.banco.buscar(
            "SELECT 1 FROM sensores WHERE coleira = ? "
            "AND horario BETWEEN ? AND ? LIMIT 1",
            (coleira, horario - 2.4, horario + 2.4),
        ):
            self.banco.gravar(
                "sensores", {"horario": horario, "coleira": coleira, **envio}
            )

    def gravar_envio(self, coleira):
        """Chamar com a trava em uso."""

        envio = self.envios.pop(coleira, None)

        if envio:
            self.banco.gravar("sensores", envio)

    def vigiar_silencio(self):

        proximo_aviso = 0

        while True:

            time.sleep(0.5)

            # Repete o aviso: sem ele por 90 s, o gateway volta a guardar
            if (self.avisar and self.conectado
                    and time.monotonic() > proximo_aviso):
                proximo_aviso = time.monotonic() + 30
                self.cliente.publish(TOPICO_SITE, "1", qos=1, retain=True)

            try:
                with self.trava:
                    for coleira in list(self.envios):
                        parada = (time.monotonic()
                                  - self.ultima_mensagem[coleira])
                        if parada > self.SILENCIO:
                            self.gravar_envio(coleira)
            except sqlite3.Error as erro:
                print(f"Leitura nao gravada: {erro}")

    def tratar_ia(self, coleira, pacote, horario=None):

        if self.ia.modelo is None:
            return

        janela = int(pacote["janela"])
        x = [float(v) for v in pacote["x"]]

        if len(x) != len(self.ia.entradas) or not all(map(math.isfinite, x)):
            raise ValueError("caracteristicas invalidas")

        horario = horario or time.time()

        # A mesma janela recebida duas vezes contaria tempo em dobro
        if self.banco.buscar(
            "SELECT 1 FROM comportamento WHERE coleira = ? AND janela = ? "
            "AND horario BETWEEN ? AND ? LIMIT 1",
            (coleira, janela, horario - 60, horario + 60),
        ):
            return

        comportamento, probabilidade = self.ia.classificar(x)

        self.banco.gravar("comportamento", {
            "horario": horario,
            "coleira": coleira,
            "janela": janela,
            "calibrado": int(pacote["calibrado"]),
            "estouros": int(pacote["estouros"]),
            "comportamento": comportamento,
            "probabilidade": round(probabilidade, 4),
            "caracteristicas": json.dumps(x),
        })


# =========================================================
# CONSULTAS DO SITE
# =========================================================

def limites_do_dia(dia):

    inicio = datetime(dia.year, dia.month, dia.day)

    return inicio.timestamp(), (inicio + timedelta(days=1)).timestamp()


def primeiro(linhas):

    return linhas[0] if linhas else None


def arredondar(linhas):

    return [
        {c: round(v, 6) if isinstance(v, float) else v
         for c, v in linha.items()}
        for linha in linhas
    ]


# Janelas que faltam entre um pacote da IA e o anterior. E calculado na
# consulta porque um pacote atrasado pode preencher a falta depois. Pausas
# longas (coleira ou site desligados) nao contam como perda no LoRa, e o
# numero da janela recomeca quando a coleira reinicia.
PERDIDAS = """
    CASE WHEN horario - LAG(horario) OVER ordem < 600
    THEN MAX(janela - LAG(janela) OVER ordem - 1, 0) ELSE 0 END
"""
ORDEM = "WINDOW ordem AS (ORDER BY horario)"


def montar_rebanho(banco, receptor):
    """A situacao atual de cada vaca."""

    vacas = banco.buscar("SELECT * FROM vacas ORDER BY coleira")

    for vaca in vacas:

        alvo = (vaca["coleira"],)

        vaca["leitura"] = primeiro(banco.buscar(
            "SELECT * FROM leituras WHERE coleira = ? "
            "ORDER BY horario DESC LIMIT 1", alvo
        ))
        vaca["comportamento"] = primeiro(banco.buscar(
            "SELECT horario, comportamento, calibrado, aceleracao, "
            "acelerometro_suspeito FROM classificacoes "
            "WHERE coleira = ? ORDER BY horario DESC LIMIT 1", alvo
        ))
        vaca["posicao"] = primeiro(banco.buscar(
            f"SELECT horario, latitude, longitude FROM sensores "
            f"WHERE coleira = ? AND {POSICAO_VALIDA} "
            f"ORDER BY horario DESC LIMIT 1", alvo
        ))

    return {
        "agora": banco.agora(),
        "demonstracao": banco.demonstracao,
        "so_demonstracao": receptor is None,
        "conectado": banco.demonstracao or receptor.conectado,
        "ia_ativa": banco.demonstracao or receptor.ia.modelo is not None,
        "vacas": vacas,
    }


def agrupar_registros(linhas):
    """Junta classificacoes seguidas e iguais em um registro so.

    As linhas chegam da mais nova para a mais antiga.
    """

    grupos = []

    for linha in linhas:

        ultimo = grupos[-1] if grupos else None

        # Uma pausa nos dados tambem encerra o registro
        if (ultimo and ultimo["comportamento"] == linha["comportamento"]
                and ultimo["de"] - linha["horario"] < 120):
            ultimo["de"] = linha["horario"]
            continue

        if len(grupos) == REGISTROS_NA_LISTA:
            break

        grupos.append({
            "comportamento": linha["comportamento"],
            "de": linha["horario"],
            "ate": linha["horario"],
        })

    return grupos


def tamanho_da_coluna(duracao):
    """Quanto tempo cada coluna do grafico de comportamento representa."""

    for limite, tamanho in ((2 * 3600, 300), (12 * 3600, 1800),
                            (3 * 86400, 3600)):
        if duracao <= limite:
            return tamanho

    return 86400


def montar_historico(banco, coleira, de, ate):
    """Tudo o que a pagina mostra de uma vaca em um periodo."""

    onde = "coleira = ? AND horario >= ? AND horario < ?"
    alvo = (coleira, de, ate)

    # Com o acelerometro com problema, a classificacao nao entra na conta
    confiavel = f"{onde} AND NOT acelerometro_suspeito"

    faixa = banco.buscar(
        f"SELECT COUNT(*) AS leituras, MIN(horario) AS de, "
        f"MAX(horario) AS ate FROM leituras WHERE {onde}", alvo
    )[0]

    series = []
    passo = banco.segundos_por_janela

    if faixa["leituras"]:

        passo = max(passo, (faixa["ate"] - faixa["de"]) / PONTOS_POR_GRAFICO)
        medias = ", ".join(f"AVG({c}) AS {c}" for c in GRAFICOS)

        series = banco.buscar(
            f"SELECT AVG(horario) AS horario, {medias} FROM leituras "
            f"WHERE {onde} "
            f"GROUP BY CAST((horario - ?) / ? AS INTEGER) ORDER BY horario",
            (*alvo, faixa["de"], passo),
        )

    resumos = ", ".join(
        f"MIN({c}) AS {c}_min, AVG({c}) AS {c}_med, MAX({c}) AS {c}_max"
        for c in GRAFICOS
    )

    total = banco.buscar(
        f"SELECT COUNT(*) AS janelas, "
        f"COALESCE(SUM(acelerometro_suspeito), 0) AS suspeitas "
        f"FROM classificacoes WHERE {onde}", alvo
    )[0]
    total.update(banco.buscar(
        f"SELECT COALESCE(SUM(faltam), 0) AS perdidas FROM (SELECT "
        f"{PERDIDAS} AS faltam FROM comportamento WHERE {onde} {ORDEM})", alvo
    )[0])
    total.update(banco.buscar(
        f"SELECT MIN(horario) AS de, MAX(horario) AS ate "
        f"FROM classificacoes WHERE {confiavel}", alvo
    )[0])

    colunas = []
    tamanho = 3600

    if total["de"] is not None:

        tamanho = tamanho_da_coluna(total["ate"] - total["de"])

        # As colunas comecam em horas cheias do horario local
        fuso = datetime.fromtimestamp(
            total["de"]
        ).astimezone().utcoffset().total_seconds()

        colunas = banco.buscar(
            f"SELECT CAST((horario + ?) / ? AS INTEGER) * ? - ? AS inicio, "
            f"comportamento, COUNT(*) * ? AS segundos "
            f"FROM classificacoes WHERE {confiavel} "
            f"GROUP BY 1, 2 ORDER BY 1",
            (fuso, tamanho, tamanho, fuso, banco.segundos_por_janela, *alvo),
        )

    trajeto = banco.buscar(
        f"SELECT horario, latitude, longitude FROM sensores "
        f"WHERE {onde} AND {POSICAO_VALIDA} ORDER BY horario", alvo
    )
    salto = max(1, math.ceil(len(trajeto) / PONTOS_NO_MAPA))

    return {
        "leituras": faixa["leituras"],
        "de": faixa["de"],
        "ate": faixa["ate"],
        "passo": passo,
        "series": arredondar(series),
        "resumo": arredondar(banco.buscar(
            f"SELECT {resumos} FROM leituras WHERE {onde}", alvo
        ))[0],
        "janelas": total["janelas"],
        "perdidas": total["perdidas"],
        "segundos_suspeitos": (
            total["suspeitas"] * banco.segundos_por_janela
        ),
        "tempos": {
            linha["comportamento"]: linha["segundos"]
            for linha in banco.buscar(
                f"SELECT comportamento, COUNT(*) * ? AS segundos "
                f"FROM classificacoes WHERE {confiavel} GROUP BY comportamento",
                (banco.segundos_por_janela, *alvo),
            )
        },
        "tamanho_da_coluna": tamanho,
        "colunas": colunas,
        "registros": agrupar_registros(banco.buscar(
            f"SELECT horario, comportamento FROM classificacoes "
            f"WHERE {confiavel} ORDER BY horario DESC LIMIT 20000", alvo
        )),
        # Mantem o ponto mais recente ao reduzir a quantidade
        "trajeto": arredondar(trajeto[::-1][::salto][::-1]),
    }


def montar_painel(banco, receptor, local):
    """A pagina com todas as vacas e dias dentro dela, em um unico arquivo.

    Abre com dois cliques, sem o Python. E um retrato: nao atualiza.
    Sem "local", nenhuma coordenada entra no arquivo.
    """

    rebanho = montar_rebanho(banco, receptor)
    hoje = datetime.fromtimestamp(rebanho["agora"]).date()
    historicos = {}

    for vaca in rebanho["vacas"]:

        coleira = vaca["coleira"]

        dias = [linha["dia"] for linha in banco.buscar(
            "SELECT date(horario, 'unixepoch', 'localtime') AS dia "
            "FROM sensores WHERE coleira = ? UNION "
            "SELECT date(horario, 'unixepoch', 'localtime') "
            "FROM comportamento WHERE coleira = ? ORDER BY dia",
            (coleira, coleira),
        )]

        historicos[coleira] = {
            dia: montar_historico(
                banco, coleira, *limites_do_dia(date.fromisoformat(dia))
            )
            for dia in {*dias, hoje.isoformat()}
        }
        historicos[coleira]["tudo"] = montar_historico(
            banco, coleira, 0, rebanho["agora"] + 1
        )

    if not local:

        for vaca in rebanho["vacas"]:
            vaca["posicao"] = None
            if vaca["leitura"]:
                vaca["leitura"].update(latitude=None, longitude=None)

        for periodos in historicos.values():
            for historico in periodos.values():
                historico["trajeto"] = []

    dados = json.dumps({
        "local": local,
        "rebanho": rebanho,
        "hoje": hoje.isoformat(),
        "historicos": historicos,
    })

    # Sem "<", nenhum texto consegue fechar a tag <script>
    dados = dados.replace("<", "\\u003c")

    with open(ARQUIVO_PAGINA, encoding="utf-8") as f:
        pagina = f.read()

    if MARCA_DO_PAINEL not in pagina:
        raise ValueError("pagina.html sem a marca do painel")

    return pagina.replace(
        MARCA_DO_PAINEL, f"const PAINEL_SALVO = {dados};", 1
    ).encode("utf-8")


def para_excel(valor):
    """Numero com virgula, como o Excel em portugues espera."""

    if isinstance(valor, float):
        return str(valor).replace(".", ",")

    return valor


def montar_csv(banco, tabela, entradas, coleira, de, ate):

    visao = {"sensores": "leituras", "comportamento": "classificacoes"}[tabela]

    # A coluna gravada so existe nos dados antigos: calcula de novo
    faltam = f", {PERDIDAS} AS faltam" if tabela == "comportamento" else ""
    ordem = ORDEM if faltam else ""

    linhas = banco.buscar(
        f"SELECT t.*{faltam}, COALESCE(v.nome, '') AS vaca FROM {visao} t "
        f"LEFT JOIN vacas v ON v.coleira = t.coleira "
        f"WHERE t.coleira = ? AND t.horario >= ? AND t.horario < ? {ordem} "
        f"ORDER BY t.horario", (coleira, de, ate)
    )

    if tabela == "sensores":
        colunas = ["horario", "coleira", "vaca"] + COLUNAS
    else:
        colunas = ["horario", "coleira", "vaca", "janela", "perdidas",
                   "calibrado", "estouros", "comportamento",
                   "probabilidade", "acelerometro_suspeito"] + entradas

    saida = io.StringIO()
    escritor = csv.writer(saida, delimiter=";", lineterminator="\r\n")
    escritor.writerow(colunas)

    for linha in linhas:

        if tabela == "comportamento":
            valores = json.loads(linha["caracteristicas"] or "[]")
            linha.update(dict.fromkeys(entradas))
            linha.update(zip(entradas, valores))
            linha["perdidas"] = linha["faltam"]

        # O Excel executaria um nome comecado por estes sinais
        if linha["vaca"][:1] in ("=", "+", "-", "@"):
            linha["vaca"] = "'" + linha["vaca"]

        linha["horario"] = datetime.fromtimestamp(
            linha["horario"]
        ).strftime("%Y-%m-%d %H:%M:%S")

        escritor.writerow([para_excel(linha[c]) for c in colunas])

    # O BOM faz o Excel reconhecer os acentos
    return saida.getvalue().encode("utf-8-sig")


def ler_vaca(pedido):
    """Confere os dados do formulario. Devolve (coleira, dados)."""

    numero = int(pedido["numero"])

    if not 1 <= numero <= 99:
        raise ValueError("o numero da coleira deve ir de 1 a 99")

    dados = {
        nome: re.sub(r"\s+", " ", str(pedido.get(nome, ""))).strip()[:200]
        for nome in DADOS_DA_VACA
    }

    if not dados["nome"]:
        raise ValueError("informe o nome da vaca")

    return f"coleira{numero:02d}", dados


# =========================================================
# SITE
# =========================================================

class Servidor(ThreadingHTTPServer):

    # No Windows, True deixaria abrir o site duas vezes na mesma porta,
    # e cada copia gravaria os dados em dobro.
    allow_reuse_address = False
    daemon_threads = True


def criar_tratador(banco, receptor):
    """Sem banco e sem receptor, so existe a demonstracao."""

    # Os dados inventados ficam na memoria, fora do banco real, e so sao
    # criados quando alguem abre a demonstracao.
    demonstracao = []
    trava = threading.Lock()

    def escolher_banco(parametros):

        if banco is not None and parametros.get("demo") != "1":
            return banco

        with trava:
            if not demonstracao:
                from demonstracao import criar_demonstracao
                demonstracao.append(criar_demonstracao(Banco(":memory:")))

        return demonstracao[0]

    class Tratador(BaseHTTPRequestHandler):

        def do_GET(self):

            self.atender(self.pagina)

        def do_POST(self):

            self.atender(self.alterar)

        def atender(self, acao):

            # Impede que outro site aberto no navegador use este servidor
            nome = self.headers.get("Host", "").rsplit(":", 1)[0]

            if nome not in ("localhost", "127.0.0.1"):
                self.responder(403, "text/plain", b"Endereco nao permitido")
                return

            try:
                acao(urlparse(self.path))
            except ConnectionError:
                pass    # a aba foi fechada antes da resposta
            except (KeyError, ValueError, TypeError, AttributeError,
                    OverflowError, OSError) as erro:
                self.responder(
                    400, "text/plain", f"Pedido invalido: {erro}".encode()
                )

        def pagina(self, url):

            parametros = {n: v[0] for n, v in parse_qs(url.query).items()}
            dados = escolher_banco(parametros)
            prefixo = "DEMONSTRACAO_" if dados.demonstracao else ""

            if url.path == "/":

                with open(ARQUIVO_PAGINA, "rb") as f:
                    self.responder(200, "text/html", f.read())

            elif url.path == "/api/rebanho":

                self.responder_json(montar_rebanho(dados, receptor))

            elif url.path == "/exportar/painel.html":

                self.responder(
                    200, "text/html",
                    montar_painel(
                        dados, receptor, parametros.get("local") == "1"
                    ),
                    f"{prefixo}painel_coleira_{date.today()}.html",
                )

            elif url.path in ("/api/historico", "/exportar/sensores.csv",
                              "/exportar/comportamento.csv"):

                coleira = parametros["coleira"]
                de, ate = float(parametros["de"]), float(parametros["ate"])

                if coleira not in dados.coleiras():
                    raise ValueError("coleira nao cadastrada")

                if not (math.isfinite(de) and math.isfinite(ate)):
                    raise ValueError("periodo")

                if url.path == "/api/historico":
                    self.responder_json(
                        montar_historico(dados, coleira, de, ate)
                    )
                    return

                tabela = url.path.split("/")[-1].removesuffix(".csv")
                self.responder(
                    200, "text/csv",
                    montar_csv(dados, tabela,
                               receptor.ia.entradas if receptor else [],
                               coleira, de, ate),
                    f"{prefixo}{coleira}_{tabela}.csv",
                )

            else:

                self.responder(404, "text/plain", b"Nao encontrado")

        def alterar(self, url):

            if banco is None:
                raise ValueError("a demonstracao nao pode ser alterada")

            # Outro site nao consegue enviar JSON para ca sem permissao
            if self.headers.get("Content-Type") != "application/json":
                raise ValueError("formato")

            tamanho = int(self.headers["Content-Length"])

            if not 0 < tamanho <= 10000:
                raise ValueError("tamanho")

            pedido = json.loads(self.rfile.read(tamanho))

            if url.path == "/api/vacas":

                coleira, vaca = ler_vaca(pedido)

                if pedido.get("nova") and coleira in banco.coleiras():
                    raise ValueError("essa coleira ja tem uma vaca")

                banco.salvar_vaca(coleira, vaca)
                self.responder_json({"coleira": coleira})

            elif url.path == "/api/vacas/remover":

                if not banco.remover_vaca(str(pedido["coleira"])):
                    raise ValueError("essa vaca ja tem dados gravados")

                self.responder_json({})

            else:

                self.responder(404, "text/plain", b"Nao encontrado")

        def responder_json(self, dados):

            self.responder(
                200, "application/json", json.dumps(dados).encode()
            )

        def responder(self, codigo, tipo, corpo, arquivo=None):

            self.send_response(codigo)
            self.send_header("Content-Type", f"{tipo}; charset=utf-8")
            self.send_header("Content-Length", str(len(corpo)))
            self.send_header("Cache-Control", "no-store")

            if arquivo:
                self.send_header(
                    "Content-Disposition", f'attachment; filename="{arquivo}"'
                )

            self.end_headers()
            self.wfile.write(corpo)

        def log_message(self, formato, *valores):
            pass

    return Tratador


def main():

    opcoes = argparse.ArgumentParser(description="Site local da coleira")
    opcoes.add_argument("--porta", type=int, default=8000)
    opcoes.add_argument("--banco", default=BANCO_PADRAO)
    opcoes.add_argument("--sem-navegador", action="store_true")
    opcoes.add_argument("--demo", action="store_true",
                        help="so a demonstracao, sem MQTT e sem banco")
    opcoes = opcoes.parse_args()

    endereco = f"http://localhost:{opcoes.porta}"

    print("Iniciando o site da coleira...")

    banco = receptor = None

    if opcoes.demo or not ler_configuracao()["MQTT_SERVIDOR"]:

        print("Modo demonstracao: vacas e dados inventados.")

    else:

        banco = Banco(opcoes.banco)

        if not banco.coleiras():
            banco.salvar_vaca(COLEIRA_PADRAO, {
                "nome": "COL01", "brinco": "", "raca": "", "observacoes": "",
            })

        # Uma copia aberta para teste, com outro banco, nao pode dizer ao
        # gateway que o site esta aberto
        receptor = Receptor(
            banco, Classificador(), avisar=opcoes.banco == BANCO_PADRAO
        )

    try:

        # 127.0.0.1: so este computador acessa o site
        servidor = Servidor(
            ("127.0.0.1", opcoes.porta), criar_tratador(banco, receptor)
        )

    except OSError:

        print(f"A porta {opcoes.porta} ja esta em uso. O site provavelmente "
              f"ja esta aberto em {endereco}")
        return

    if receptor:
        receptor.iniciar()
        threading.Thread(target=banco.copiar_todo_dia, daemon=True).start()

    print()
    print(f"Site da coleira: {endereco}")
    print("Deixe esta janela aberta. Para parar, aperte Ctrl + C.")
    print()

    if not opcoes.sem_navegador:
        webbrowser.open(endereco)

    try:
        servidor.serve_forever()
    except KeyboardInterrupt:
        if receptor:
            receptor.parar()
        print("Site encerrado.")


if __name__ == "__main__":
    main()
