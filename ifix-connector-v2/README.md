# Conector Moiras: candidatos para la arquitectura objetivo v2

**Línea base experimental para QAS aislado; no conectar a iFix ni a Pipeline
Manager operativos.** La arquitectura v2 es una propuesta, no una arquitectura
aprobada. Esta carpeta contiene dos candidatos para comparar en sombra:
**Azure Functions** y **Azure Container Apps**. Comparten la transformación y
los registros; no despliegan recursos ni modifican el conector existente.

`ALLOW_QAS_PUBLICATION=true` es obligatorio para ambos. Es una declaración del
operador, no una comprobación técnica de que el broker o sus suscriptores sean
de prueba. No se garantiza entrega sin pérdida, orden por equipo, latencia ni
procesamiento por iFix.

## Alcance respecto de la especificación v2

| Tema | Implementado en esta línea base | Pendiente / límite |
|---|---|---|
| Plataforma (§7, D4) | Trigger de Functions y consumidor Python con checkpoint store para Container Apps. | Comparar en QAS con los mismos casos y decidir plataforma. No se crea Flex, Container Apps ni infraestructura. |
| Entrada (§5) | JSON plano; CloudEvent estructurado con `data` objeto/cadena o `data_base64`; modo AMQP binario con propiedades `cloudEvents_` o `cloudEvents:`. | Confirmar en QAS el cuerpo y las propiedades realmente entregadas por Event Grid y expuestas por cada SDK (T1). No se afirma compatibilidad con otros formatos. |
| Contrato (§5.3) | Transformación compartida sin campos nuevos en el payload; pruebas comparan bytes con el conector saneado de este repo. | Validar contra el conector original y datos reales del proveedor, incluidos los valores no convertibles. `/`, `+`, `#` y NUL en `Equipo` se rechazan; esto restringe el código original. |
| Fallidos (§10.2) | JSON inválido, CloudEvent inválido o `Equipo` inválido se guarda en Blob bajo `invalid/`, con cuerpo original, propiedades compatibles, motivo y metadatos disponibles, antes de terminar. | Blob es una alternativa de archivo para este prototipo, **no** el Event Hub o cola de fallidos de la propuesta. No hay cola, gestión operativa de fallidos ni reproceso automático; R7 sigue pendiente. Los tipos de propiedades no soportados bloquean el procesamiento en vez de descartarse. |
| Publicación | TLS y autenticación, QoS 1, sin retain y espera de PUBACK; conexión nueva por evento. | PUBACK solo confirma al broker. El costo de TLS por evento y la latencia deben medirse. QoS y sesión del cliente iFix siguen sin confirmar. |
| Checkpoint | Functions: lote de un evento y reintentos indefinidos. Container Apps: checkpoint explícito después del PUBACK o registro durable de un inválido; fallos esperados se reintentan sin avanzar. | El comportamiento de reintentos en Flex, reasignaciones y fallos reales debe validarse. Con reintentos finitos, Functions puede avanzar tras agotarlos. |
| Colisiones (§5.4) | Mapa tópico → primer `Equipo` original en Blob con creación condicional; una colisión genera log de error, sin cambiar el tópico ni suprimir el envío. | Configurar una alerta real y validar inventario. El mapa es por contenedor y retiene el primer valor; no es un catálogo de equipos. |
| Orden y duplicados (§4.4, D10) | En QAS se mantiene la opción A: se publica todo lo válido sin suprimirlo. | **No se detectan ni cuentan duplicados ni atrasados**: la identidad por muestra y la semántica/formato de `Fecha` no están confirmados. No se interpreta `Fecha` como hora de origen. R4/R5 y T4 no están implementados. |
| Partición por equipo (§4.3) | Se conserva el orden de procesamiento recibido en una partición durante la ejecución normal del candidato, sin afirmar orden de origen. | Configurar y probar la `PartitionKey` en el tramo de ingesta; Event Grid puede reordenar antes de Event Hubs y la clave no identifica la partición. |
| Tiempos y operación (§4, §9) | Log JSON `broker_ack` con latencia desde Event Hubs y, si llega un CloudEvent `MQTT.EventPublished` con `time` textual válido, una latencia candidata desde Event Grid. | No se mide la edad en Pipeline Manager, no hay umbrales, métricas agregadas, conciliación ni alertas desplegadas. El `time` debe validarse en T1; ausencia o formato no reconocido da `null`. |
| Seguridad (§8) | Sin credenciales incluidas; SDK con identidad, broker con TLS y credenciales externas. | RBAC, redes, certificados, expiración, acceso público de Event Grid y rotación de la credencial expuesta se gestionan fuera de esta carpeta. |

### Contrato

En las entradas aceptadas, `Equipo` sustituye `DMR` por `SMR`; en el tópico
`devices/<Equipo>` se sustituyen espacios y guiones por `_`. `Fecha` permanece
intacta y se intenta convertir a `float` cada otra propiedad. Si no se puede
convertir, se conserva su valor y se registra una advertencia, como en la
versión saneada existente. El JSON se serializa con `json.dumps`; no se añaden
campos. La codificación y el comportamiento con valores extremos deben
validarse frente al original en QAS.

## Archivos y flujo

- `common/`: configuración, normalización, publicación MQTT, registros Blob y
  procesamiento común.
- `function_app.py`, `host.json`: candidato Functions Python v2.
- `container_app.py`, `Dockerfile`: candidato de proceso continuo para
  Container Apps, usando el SDK de Event Hubs.
- `preview_record.py`: vista local sin publicación de un registro descargado.
- `tests/`: pruebas de contrato y de comportamiento ante errores.

Para cada evento válido, ambos candidatos escriben el cuerpo original y sus
propiedades soportadas en `received/`, consultan el mapa de tópicos y publican
en el broker de pruebas. Para un inválido escriben `invalid/` con motivo y no
publican. Los registros contienen datos potencialmente sensibles; restringir
acceso, definir cifrado, retención y política de borrado.

Cada intento crea un blob nuevo con UUID. **No** hay ID estable, deduplicación,
índice de entregas ni estado durable que distinga cada PUBACK; la ruta
`received/` no demuestra que se haya publicado. `offset` y `sequence_number`
no son únicos globalmente; `partition_key` no es el ID de partición. Functions
no registra el ID de partición porque no está disponible en este adaptador; el
SDK de Container Apps sí lo registra. Ante errores de almacenamiento se
interrumpe el procesamiento; no se continúa como si se hubiera archivado.

Los logs `publication_start`, `broker_ack`, `invalid` y `topic_collision`
facilitan el análisis en QAS, pero un reintento puede producir varios registros
y no equivale a un conteo de eventos únicos. `broker_ack` no demuestra
procesamiento por iFix. No se registra el cuerpo en logs.

## Configuración de prueba

Usar un Event Hub y un broker **aislados**, suscriptores de prueba y grupos de
consumidores distintos para Functions y Container Apps. Crear previamente los
contenedores Blob. No usar el grupo ni los checkpoints del flujo actual.

| Variable | Uso |
|---|---|
| `ALLOW_QAS_PUBLICATION` | Debe ser `true`. |
| `EventHubConnection__fullyQualifiedNamespace` | Namespace de Event Hubs. No configurar una cadena de conexión bajo `EventHubConnection`. |
| `EVENTHUB_NAME` | Event Hub de pruebas. |
| `EVENTHUB_CONSUMER_GROUP` | Grupo dedicado al candidato. |
| `RECORDS_ACCOUNT_URL` | URL HTTPS de la cuenta Blob, sin credenciales ni parámetros. |
| `RECORDS_CONTAINER` | Contenedor existente para registros y mapa de tópicos. |
| `MQTT_BROKER` | Host del broker de pruebas. |
| `MQTT_PORT` | Puerto TLS; `8883` por defecto. |
| `MQTT_USERNAME`, `MQTT_PASSWORD` | Par de credenciales si se usa autenticación por usuario. |
| `MQTT_CLIENT_CERT`, `MQTT_CLIENT_KEY` | Rutas del par certificado/clave cliente si se usa mTLS. |
| `MQTT_CA_CERT` | Opcional: ruta de la CA de pruebas; sin ella se usa el almacén del sistema. |
| `CHECKPOINT_CONTAINER` | Solo Container Apps: contenedor existente de checkpoints y propiedad de particiones, en la misma cuenta indicada por `RECORDS_ACCOUNT_URL`. |
| `FUNCTIONS_WORKER_RUNTIME` | Solo Functions: `python`. |
| `AzureWebJobsStorage__accountName` | Solo Functions: cuenta del host para checkpoints y otros usos del runtime, usando identidad en Azure público. |

Se requiere el par usuario/contraseña o certificado/clave cliente; ambos pueden
coexistir. Las rutas de certificados deben existir dentro del entorno de
ejecución. No incluir secretos ni claves en el repositorio o en la imagen;
usar un almacén seguro y referencias o montajes aprobados.

En Azure, asignar identidad administrada y `Azure Event Hubs Data Receiver` en
el Event Hub, además de acceso Blob para registros y checkpoints. Para el
contenedor de registros y el checkpoint store del SDK se requiere, como mínimo,
`Storage Blob Data Contributor`; el host de Functions requiere permisos
adicionales para `AzureWebJobsStorage`, por ejemplo `Storage Blob Data Owner`
para checkpoints. Revisar otros permisos del host, Key Vault, DNS, rutas
privadas y firewall antes de desplegar. `DefaultAzureCredential` puede elegir
otras credenciales disponibles: verificar la identidad efectiva.

## Ejecución local

Con Python 3.11 y conectividad a servicios **de prueba aislados**:

```powershell
cd ifix-connector-v2
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python -m unittest discover -s tests -v
```

Para Functions instalar Core Tools v4 y crear localmente `local.settings.json`
con `IsEncrypted: false` y un objeto `Values` con los ajustes de Functions y
los comunes. El archivo está ignorado por Git: protegerlo y no compartirlo.
Comprobar el aislamiento y arrancar desde esta carpeta con `func start`.

Para el candidato Container Apps, cargar los ajustes comunes y
`CHECKPOINT_CONTAINER` en el entorno local mediante un mecanismo seguro y
ejecutar `python container_app.py`. La imagen se construye desde esta carpeta
con `docker build -t ifix-connector-v2-qas .`; se necesita un daemon Docker.
No pasar contraseñas en línea de comandos ni usar certificados operativos.

En ambos casos, usar credenciales locales con permisos sobre recursos de QAS;
por ejemplo, `DefaultAzureCredential` puede usar una sesión de Azure CLI. Una
primera ejecución sin checkpoint comienza **desde el inicio de la retención**
(`fromStart` / `-1`): puede reproducir datos antiguos. No dirigirla a un
broker operativo. Para revisar un blob descargado sin conexión ni publicación:

```powershell
python preview_record.py .\registro.json
```

La vista puede mostrar el payload: tratar su salida como sensible. Un registro
inválido seguirá siendo inválido; no se corrige ni se envía automáticamente.
El uso de la vista no constituye un procedimiento de replay aprobado.

## Riesgos y pruebas pendientes antes de producción

1. **Frescura y orden:** confirmar con Solinpec qué representa `Fecha`, su
   formato, zona horaria, sincronización e identidad de muestra; acordar D10 y
   D11 con los dueños del proceso. Un envío cada 30 s no deja margen para
   garantizar un intervalo de 30 s en el destino.
2. **Recuperación:** con Functions, el checkpoint se retrasa mientras la política
   de reintentos está activa; comprobar el comportamiento real en Flex. En
   Container Apps, la recepción síncrona puede detener **todas las particiones
   asignadas a una instancia** mientras un callback reintenta. Una excepción
   inesperada bloquea checkpoints posteriores de esa partición hasta reiniciar
   el proceso; se requiere alerta y recuperación operativa. La reasignación
   durante una publicación debe probarse: puede haber duplicados o alteración
   de orden. Ni los reintentos ni el archivo protegen de superar la retención
   de Event Hubs o de fallos anteriores a su ingesta.
3. **Entrega:** un fallo después de PUBACK y antes del checkpoint puede
   republicar. El broker o iFix pueden perder datos después del PUBACK.
   Confirmar sesión persistente, QoS, capacidad de cola y comportamiento de
   iFix; no se implementa HA del broker.
4. **Fallidos y replay:** implementar y aprobar un almacén/cola operativo,
   conciliación, clasificación, monitoreo y recuperación con autorización;
   nunca reenviar históricos ciegamente al tópico operativo. El preview es
   local y no es una cola ni un reprocesador de producción.
5. **QAS:** ejecutar T1–T7 y F1–F10 de la especificación con ambos candidatos,
   incluidas pruebas de caída de broker y Storage, reasignación de particiones,
   colisión y comparación de contrato. Acordar umbrales y medir latencia,
   retención, RTO y RPO. No afirmar cumplimiento de R1–R11 antes de esas
   pruebas y decisiones.

## Referencias

Basado en *Moiras · Arquitectura objetivo propuesta, v2* (9-dic-2026),
secciones 4, 5, 7, 9–12 y decisiones D4, D10 y D11.

- [Trigger de Event Hubs](https://learn.microsoft.com/azure/azure-functions/functions-bindings-event-hubs-trigger)
- [Procesamiento confiable con Functions](https://learn.microsoft.com/azure/azure-functions/functions-reliable-event-processing)
- [SDK de Event Hubs para Python](https://learn.microsoft.com/python/api/overview/azure/eventhub-readme)
- [Esquema de ruteo MQTT de Event Grid](https://learn.microsoft.com/azure/event-grid/mqtt-routing-event-schema)
- [CloudEvents sobre AMQP](https://github.com/cloudevents/spec/blob/main/cloudevents/bindings/amqp-protocol-binding.md)
