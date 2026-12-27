"""Le a configuracao do servidor MQTT nas variaveis de ambiente.

As senhas ficam fora do codigo. Sem MQTT_SERVIDOR, o site abre so a
demonstracao.
"""

import os

PADRAO = {
    "MQTT_SERVIDOR": "",
    "MQTT_PORTA": "8883",
    "MQTT_USUARIO": "",
    "MQTT_SENHA": "",
}


def ler_configuracao():

    return {nome: os.environ.get(nome, valor)
            for nome, valor in PADRAO.items()}


def preparar_mqtt(cliente, configuracao):
    """Coloca usuario, senha e criptografia. Devolve (servidor, porta)."""

    porta = int(configuracao["MQTT_PORTA"])

    if configuracao["MQTT_USUARIO"]:
        cliente.username_pw_set(
            configuracao["MQTT_USUARIO"], configuracao["MQTT_SENHA"]
        )

    if porta == 8883:
        cliente.tls_set()       # confere o certificado do servidor

    return configuracao["MQTT_SERVIDOR"], porta
