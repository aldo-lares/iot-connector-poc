# Conector Event Hubs → MQTT

Este conector recibe eventos JSON de Azure Event Hubs y los publica en MQTT. No
se conecta directamente a iFIX: necesita que otra fuente envíe los eventos a
Event Hubs.

Para cada evento, cambia `DMR` por `SMR` en `Equipo`, convierte los demás campos
salvo `Fecha` a números cuando es posible y publica en
`devices/<Equipo_normalizado>`, reemplazando espacios y guiones por `_`.
Los eventos deben ser objetos JSON con un `Equipo` no vacío.

## Configuración

Se requiere Python 3.9 o posterior, acceso a Event Hubs y un broker MQTT. Instala
las dependencias con `pip install -r requirements.txt` y configura estas
variables fuera del repositorio:

| Variable | Descripción |
| --- | --- |
| `CONN_STR` | Cadena de conexión de Event Hubs con `EntityPath`. Obligatoria. |
| `MQTT_BROKER` | Host del broker. Obligatorio. |
| `MQTT_PORT` | Puerto MQTT. Por defecto: `8883`. |
| `MQTT_TLS` | `true` por defecto. `false` solo para pruebas en redes confiables. |
| `MQTT_CA_CERT` | Ruta opcional a una CA de confianza para TLS. |
| `MQTT_USERNAME` / `MQTT_PASSWORD` | Credenciales opcionales; deben proporcionarse juntas. |
| `CONSUMER_GROUP` | Grupo de consumidores; por defecto, `$Default`. |

Ejemplo en PowerShell, con un broker y Event Hubs ya configurados:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
$env:CONN_STR = "<cadena-de-event-hubs>"
$env:MQTT_BROKER = "<host-del-broker>"
$env:CONSUMER_GROUP = '$Default'
python app2.py
```

`app2.py` comienza con eventos nuevos; `app.py` comienza con los eventos más
antiguos disponibles. Las variables de entorno deben pasarse de forma segura;
no pongas credenciales en el código, imágenes, archivos de ejemplo ni comandos
que se guarden en el historial. Para ejecutar el contenedor, construye la imagen
con `docker build -t ifix-connector .` y proporciona estas variables mediante
el mecanismo de secretos de tu plataforma.

Los archivos originales contenían una credencial; debe revocarse o rotarse antes
de usar una nueva. Las copias originales y respaldos no deben subirse al repositorio.

El manifiesto original de Mosquitto no se incluye: exponía un broker anónimo con
un `LoadBalancer`. Usa un broker con autenticación, TLS y acceso de red
restringido. Para pruebas locales sin TLS configura explícitamente
`MQTT_TLS=false` y el puerto correspondiente.

## Monitor local

Ejecuta `python monitor.py` en otra terminal con las mismas variables `MQTT_*`
del conector y abre `http://127.0.0.1:8080`. `CONN_STR` no es necesaria para el
monitor. El puerto HTTP puede cambiarse con `MONITOR_PORT`.

El monitor se suscribe a `devices/#` y muestra los últimos 100 mensajes recibidos
desde que se inició. Solo escucha en localhost y no guarda los mensajes en disco.
El estado mostrado es el de su propia conexión MQTT, no el del conector ni el de
Event Hubs. No lo expongas a la red: los mensajes pueden contener datos sensibles.

## Limitaciones

La publicación usa MQTT QoS 1 y espera la confirmación del broker antes de
continuar; un error interrumpe el procesamiento del lote. Los JSON inválidos o
sin un `Equipo` válido se omiten. El cliente no configura almacenamiento de
checkpoints: los reinicios o fallos pueden perder o repetir eventos, por lo que
no ofrece entrega garantizada de extremo a extremo.

No se incluye un simulador de Event Hubs. Para una prueba completa se necesita
una fuente de eventos compatible y un suscriptor MQTT.
