# Conector Event Hubs → MQTT

Este proyecto recibe telemetría JSON de Azure Event Hubs, la transforma y la
publica en un broker MQTT. Incluye un monitor web local para observar los
mensajes publicados.

```text
iFIX u otra fuente → Event Hubs → conector Python → broker MQTT → monitor web
                        ↑                            ↑
                 evento de prueba             suscripción devices/#
```

La conexión directa a iFIX **no está implementada**: una fuente externa debe
enviar los eventos a Event Hubs. El monitor es un suscriptor independiente del
broker; no recibe eventos directamente de Event Hubs.

## Archivos principales

| Archivo | Función |
| --- | --- |
| `app2.py` | Inicia el conector para consumir eventos nuevos. |
| `app.py` | Inicia el conector desde los eventos más antiguos disponibles. |
| `connector.py` | Configura las conexiones, transforma y publica los eventos. |
| `monitor.py` y `monitor.html` | Ejecutan y muestran el monitor web local. |
| `requirements.txt` | Dependencias Python fijadas a una versión. |
| `Dockerfile` | Construye una imagen del conector que ejecuta `app2.py`. |

## Cómo procesa los eventos

El conector se conecta primero a MQTT y después recibe lotes de Event Hubs.
Para cada evento:

1. Interpreta el cuerpo como un objeto JSON con un campo `Equipo` de tipo texto
   y no vacío.
2. Reemplaza `DMR` por `SMR` en `Equipo`. Rechaza equipos que contengan `/`,
   `+`, `#` o el carácter nulo, porque se usan para construir el topic MQTT.
3. Intenta convertir a número los valores de todos los campos salvo `Equipo` y
   `Fecha`. Si una conversión falla, conserva el valor y registra una advertencia.
4. Construye el topic `devices/<equipo>`, sustituyendo espacios y guiones por
   `_`, y publica el JSON con QoS 1. Espera hasta 10 segundos la confirmación
   de publicación del broker.

Ejemplo de entrada:

```json
{"Equipo":"DMR-1 A","Fecha":"2026-01-01T12:00:00Z","Temperatura":"23.5"}
```

Salida en `devices/SMR_1_A`:

```json
{"Equipo":"SMR-1 A","Fecha":"2026-01-01T12:00:00Z","Temperatura":23.5}
```

Los JSON inválidos y los eventos sin un `Equipo` válido se registran y se
omiten. Una publicación fallida o no confirmada interrumpe el procesamiento
del lote. El conector no almacena checkpoints; no garantiza entrega de extremo
a extremo y, ante fallos o reinicios, puede perder o repetir eventos.

## Requisitos

- Python 3.9 o posterior y acceso de red a Event Hubs y al broker MQTT.
- Una cadena de conexión de Event Hubs con `EntityPath` y permiso de lectura.
- Un broker MQTT accesible con los permisos necesarios para publicar y
  suscribirse a `devices/#`.
- Para enviar el evento de prueba de abajo, una cadena de conexión con permiso
  de envío al mismo Event Hub.

No se incluye un broker MQTT ni un simulador de Event Hubs. El manifiesto
original de Mosquitto no se incluye porque exponía un broker anónimo con un
`LoadBalancer`. Usa un broker con autenticación, TLS y acceso de red restringido.

## Variables de entorno

Configura las variables en el entorno de cada proceso, no en los archivos del
repositorio:

| Variable | Uso | Valor predeterminado |
| --- | --- | --- |
| `CONN_STR` | Cadena de Event Hubs con `EntityPath`; obligatoria para el conector. | Ninguno |
| `CONSUMER_GROUP` | Grupo de consumidores de Event Hubs. | `$Default` |
| `MQTT_BROKER` | Host del broker; obligatorio para conector y monitor. | Ninguno |
| `MQTT_PORT` | Puerto del broker. | `8883` |
| `MQTT_TLS` | `true` para TLS o `false` para desactivarlo. | `true` |
| `MQTT_CA_CERT` | Ruta opcional a una CA de confianza para TLS. | CA predeterminada del sistema |
| `MQTT_USERNAME` / `MQTT_PASSWORD` | Credenciales del broker; si se usa una, deben configurarse ambas. | Ninguna |
| `MONITOR_PORT` | Puerto HTTP local del monitor. | `8080` |

Usa `MQTT_TLS=false` solo para pruebas en redes confiables. No guardes
credenciales en el código, imágenes, archivos de ejemplo ni comandos del
historial. Las variables de entorno también pueden ser accesibles a procesos
con permisos suficientes; en despliegues usa el mecanismo de secretos de la
plataforma. La credencial incluida en los archivos originales debe revocarse o
rotarse; no subas esos archivos ni sus respaldos al repositorio.

## Ejecución local de extremo a extremo

Los siguientes pasos usan PowerShell y servicios de Event Hubs y MQTT ya
configurados. Desde la raíz del repositorio entra en la carpeta del conector
antes de ejecutar los comandos:

```powershell
cd ifix-connector
```

### 1. Instalar dependencias

```powershell
python -m venv .venv
.\.venv\Scripts\python -m pip install -r requirements.txt
```

### 2. Configurar y ejecutar el conector

En una terminal, configura el host y los valores que correspondan a tu broker.
El ejemplo solicita la cadena de Event Hubs sin mostrarla al escribir:

```powershell
$env:MQTT_BROKER = "<host-del-broker>"
$env:MQTT_PORT = "8883"
$env:CONSUMER_GROUP = '$Default'
$secret = Read-Host "Cadena de Event Hubs con permiso de lectura" -AsSecureString
$env:CONN_STR = [System.Net.NetworkCredential]::new("", $secret).Password
```

Si el broker exige credenciales, configúralas también en esa terminal:

```powershell
$env:MQTT_USERNAME = Read-Host "Usuario MQTT"
$secret = Read-Host "Contraseña MQTT" -AsSecureString
$env:MQTT_PASSWORD = [System.Net.NetworkCredential]::new("", $secret).Password
```

Para una CA privada configura `MQTT_CA_CERT` con la ruta del certificado.
Después inicia el conector:

```powershell
.\.venv\Scripts\python app2.py
```

`app2.py` parte
de eventos nuevos; sustituye `app2.py` por `app.py` para partir de los eventos
más antiguos que aún estén disponibles.

### 3. Iniciar el monitor

En otra terminal, configura las mismas variables `MQTT_*` para el mismo broker,
incluidas las credenciales y la CA si corresponden. No necesita `CONN_STR`:

```powershell
$env:MQTT_BROKER = "<host-del-broker>"
$env:MQTT_PORT = "8883"
.\.venv\Scripts\python monitor.py
```

Abre [http://127.0.0.1:8080](http://127.0.0.1:8080). Espera a que indique
**Broker conectado**. El monitor muestra mensajes recibidos después de
suscribirse, permite filtrar por topic y conserva en memoria los últimos 100;
el contenido de cada mensaje se limita a 16 KiB en la vista. No guarda mensajes
en disco y el contador se reinicia al reiniciar el monitor.

El estado indica únicamente la conexión MQTT **del monitor**: no confirma que
el conector o Event Hubs estén funcionando. La página escucha solo en
`127.0.0.1`; no la expongas a la red, ya que los mensajes pueden contener datos
sensibles.

### 4. Enviar y observar un evento de prueba

Con el conector y el monitor en ejecución, envía un evento al mismo Event Hub
desde una tercera terminal. La cadena de envío puede ser diferente de la
cadena de lectura; debe incluir `EntityPath` y tener permiso de envío.

```powershell
$secret = Read-Host "Cadena de Event Hubs con permiso de envío" -AsSecureString
$env:SEND_CONN_STR = [System.Net.NetworkCredential]::new("", $secret).Password
@'
import json
import os
from azure.eventhub import EventData, EventHubProducerClient

event = {"Equipo": "DMR-1 A", "Fecha": "2026-01-01T12:00:00Z", "Temperatura": "23.5"}
with EventHubProducerClient.from_connection_string(os.environ["SEND_CONN_STR"]) as producer:
    batch = producer.create_batch()
    batch.add(EventData(json.dumps(event)))
    producer.send_batch(batch)
print("Evento de prueba enviado a Event Hubs")
'@ | .\.venv\Scripts\python -
```

El monitor debería mostrar `devices/SMR_1_A` con `Equipo` igual a `SMR-1 A`
y `Temperatura` igual a `23.5`. El mensaje de confirmación del productor solo
indica el envío a Event Hubs; la aparición en el monitor comprueba el recorrido
hasta MQTT. El conector no imprime una señal explícita de que ya empezó a
recibir de Event Hubs: si el primer evento se envió antes de que `app2.py`
estuviera escuchando, envía otro después de iniciarlo.

Para detener el conector o el monitor, usa `Ctrl+C` en su respectiva terminal.
La simulación local usada durante el desarrollo fue temporal y no forma parte
del repositorio; no sustituye esta prueba con servicios configurados.

## Docker

Con Docker disponible, construye la imagen desde `ifix-connector`:

```powershell
docker build -t ifix-connector .
docker run --rm -e CONN_STR -e CONSUMER_GROUP -e MQTT_BROKER -e MQTT_PORT -e MQTT_TLS -e MQTT_USERNAME -e MQTT_PASSWORD ifix-connector
```

Docker toma los valores definidos en la terminal. Ajusta la dirección del
broker para que sea accesible **desde el contenedor**, y si usas una CA privada,
móntala como archivo legible por el usuario del contenedor y configura
`MQTT_CA_CERT` con su ruta dentro del contenedor. Las variables del contenedor
pueden quedar visibles mediante las herramientas de administración de Docker;
usa un mecanismo de secretos apropiado para producción. La imagen contiene el
conector, **no** el monitor.

## Diagnóstico y pruebas

- **El monitor indica desconexión:** revisa host, puerto, TLS, CA, credenciales
  y permisos de suscripción. El monitor reintenta conectarse.
- **El monitor está conectado pero no aparecen mensajes:** confirma que el
  conector esté activo, que ambos usen el mismo broker y que los eventos se
  envíen al Event Hub correcto y el conector use el grupo de consumidores
  esperado. Revisa las advertencias del conector por JSON o `Equipo` inválidos.
- **Falla una publicación:** revisa los permisos de publicación y la conexión
  MQTT. El conector registra o propaga el error; QoS 1 no garantiza el recorrido
  completo desde la fuente hasta el consumidor.

Para ejecutar las pruebas locales sin conectarse a los servicios:

```powershell
.\.venv\Scripts\python -m unittest discover -s tests -v
```
