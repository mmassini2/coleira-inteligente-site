# Coleira Inteligente: site de monitoramento

Site que mostra, em tempo quase real, o comportamento e a localização de vacas
que usam uma coleira com sensores. Faz parte do meu TCC no Inatel.

**[Abrir a demonstração](https://mmassini2.github.io/coleira-inteligente-site/)**
(vacas e dados inventados, não precisa instalar nada)

![Tela Ao vivo, com o comportamento atual e as leituras dos sensores](docs/imagens/aovivo.png)

## O que o site faz

- **Rebanho:** a situação de cada vaca e a posição de todas no mapa.
- **Ao vivo:** comportamento atual, temperatura, umidade, luminosidade, bateria e GPS.
- **Histórico:** gráficos por período, trajeto e exportação para o Excel (CSV).
- **Arquivo para enviar:** gera uma página única com o histórico, que abre sem instalar nada.
- **Avisos:** coleira sem enviar dados e acelerômetro com medidas fora do normal.

## Como funciona

```mermaid
flowchart LR
  A[Coleira<br>ESP32 e sensores] -- LoRa --> B[Gateway<br>ESP32]
  B -- MQTT --> C[Servidor<br>Python]
  C --> D[(SQLite)]
  C --> E[Página<br>HTML e JavaScript]
```

A coleira resume o movimento em 18 características a cada 5 segundos. O servidor
recebe esses valores e uma rede neural (scikit-learn) estima se a vaca está
pastando, caminhando, descansando ou em outra atividade.

Este repositório tem só o site. Os códigos da coleira e do gateway e o modelo
treinado não estão aqui.

## Tecnologias

- **Servidor:** Python, com `http.server`, SQLite e paho-mqtt
- **Página:** HTML, CSS e JavaScript sem framework, com gráficos em SVG
- **Mapa:** Leaflet e OpenStreetMap

## Como executar

Precisa do Python 3.10 ou mais novo.

```
pip install -r requirements.txt
python servidor.py
```

O site abre em http://localhost:8000 no modo demonstração. Para receber dados de
uma coleira, defina as variáveis de ambiente `MQTT_SERVIDOR`, `MQTT_PORTA`,
`MQTT_USUARIO` e `MQTT_SENHA`.

## Resultados e limites

Na base pública [DB-Cow-Walking](https://github.com/WASP-lab/db-cow-walking), o
modelo acertou cerca de 74% das janelas (F1 macro de 0,69), sempre testado em
uma vaca que não participou do treino.

O modelo **ainda não foi validado em vacas usando esta coleira**. Por isso, o
site apresenta o comportamento como uma estimativa.

## Mais telas

![Tela Rebanho](docs/imagens/rebanho.png)

![Tela Histórico](docs/imagens/historico.png)

## Autor

Murilo Luiz Massini
