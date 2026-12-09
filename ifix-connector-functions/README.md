# Línea base del conector para Azure Functions

**Solo para QAS con un broker y consumidores de prueba aislados. No conectar
esta versión a iFix, Pipeline Manager ni a un entorno operativo.** La variable
de habilitación es una declaración del operador: el código no puede verificar
que el broker realmente esté aislado.

Esta carpeta es una propuesta ejecutable para el equipo, no un despliegue ni
una garantía de entrega sin pérdida, orden por equipo o frescura de 30 s. La
arquitectura objetivo y la integración real con iFix aún requieren validación.
El conector saneado existente permanece en `../ifix-connector/`; no es el
mismo código original que corre en el piloto.

## Flujo

1. El trigger de Event Hubs recibe un evento por invocación, usando un grupo
   de consumidores dedicado y autenticación basada en identidad.
2. Se guarda el cuerpo **original**, en base64, junto con metadatos disponibles
   en Blob Storage. Si falla esta escritura, no se publica el evento.
3. Se interpreta el JSON directo o un CloudEvent estructurado; se conserva el
   contrato de transformación del conector para las entradas aceptadas.
4. Se conecta al broker de pruebas mediante TLS y autenticación, publica con
   QoS 1 y espera confirmación del broker. Un fallo hace fallar la invocación.
5. Si el evento es inválido, permanece archivado, se registra un error y no se
   publica. La invocación termina: el checkpoint puede avanzar. Debe existir
   una alerta y una revisión manual; **no hay reprocesador automático**.

Para un evento válido, la salida sigue siendo el objeto JSON con `Equipo`
transformado de `DMR` a `SMR`, `Fecha` sin modificar y las demás propiedades
convertidas a `float` cuando es posible. El tópico es
`devices/<Equipo>`, sustituyendo espacios y guiones por `_` únicamente en el
tópico. No se agregan metadatos al payload. Si un valor no se convierte, se
conserva y se registra una advertencia, como en la versión saneada.

## Qué cambió y por qué

La columna «Antes» describe `app2.py` del paquete original, no la carpeta
`ifix-connector/` ya saneada de este repositorio.

| Aspecto | Antes | Línea base | Motivo y límite |
|---|---|---|---|
| Ejecución | Proceso Python en contenedor, consumidor continuo con `receive_batch`. | Functions Python v2, trigger de Event Hubs y un evento por invocación. | Adaptación al servicio propuesto; configuración del host en `host.json`. |
| Python y bibliotecas | Python 3.9, `azure-eventhub` 5.11.1 y Paho 1.6.1. | Compatible con Python 3.11; bibliotecas de Functions, identidad, Blob Storage y Paho 2.x fijadas en `requirements.txt`. | Separar recepción gestionada, archivo y publicación; validar versiones y soporte antes del despliegue. |
| Secretos de Event Hubs | Cadena SAS incluida en código original y configurable por entorno. | Conexión del trigger por identidad y namespace; no se incluye cadena SAS. | Reducir exposición de credenciales. La clave anterior debe rotarse o revocarse independientemente de este cambio. |
| Grupo consumidor | `$Default`. | `EVENTHUB_CONSUMER_GROUP` obligatorio y dedicado. | Evitar competir con otros consumidores; coordinar cuotas y acceso. |
| Posición y checkpoint | `@latest` y checkpoint sin almacenamiento persistente. | Checkpoint gestionado por el host en `AzureWebJobsStorage`; `fromStart` si no existe checkpoint; lote máximo y frecuencia de checkpoint de 1. | Recuperar desde la retención disponible, no solo eventos nuevos. Una primera ejecución o pérdida de checkpoints **reproduce eventos antiguos**. |
| Archivo | Sin copia durable propia de cada evento. | Un blob JSON nuevo con cuerpo original y metadatos por intento, antes de publicar. | Conservar evidencia incluso si el contenido es inválido; exige cuenta, permisos, retención, monitoreo y recuperación operativa. No es una cola ni prueba de entrega. |
| Formato de entrada | Objeto JSON plano. | JSON directo o CloudEvent estructurado con `data` objeto/cadena JSON o `data_base64`. | Cubrir el posible enrutamiento MQTT de Event Grid, aún no confirmado. Solo se identifica como CloudEvent si incluye `specversion` 1.0, `id`, `source` y `type`; no se soportan todos los modos de CloudEvents. |
| Validación | JSON inválido o sin `Equipo` se descarta; otros tipos podían fallar. | Cuerpo inválido, `Equipo` ausente, vacío, no textual o con `/`, `+`, `#` o NUL se archiva y registra sin publicar. | Evitar publicar entradas ambiguas o tópicos no aceptados por esta línea base. `/` es una restricción adicional respecto del original y debe acordarse con el proveedor. |
| Transformación | Reemplazo de prefijo y conversión numérica; valores no convertibles permanecen. | Misma transformación para las entradas aceptadas, sin campos nuevos. | Mantener el contrato existente y evitar alterar el payload de iFix. |
| MQTT | QoS 0, sin verificar `publish`, broker sin TLS ni autenticación en la configuración original. | TLS con verificación de certificado y autenticación obligatoria, QoS 1, sin retain y espera de PUBACK. | Mejorar seguridad y detectar fallos hasta el broker. PUBACK **no confirma** la recepción ni el procesamiento por iFix. |
| Conexión MQTT | Conexión inicial síncrona, cliente aleatorio con 1001 posibles ID. | ID con UUID y conexión nueva por invocación, cerrada al terminar. | Evitar colisiones y simplificar la línea base; el costo de TLS por mensaje puede afectar latencia y capacidad y debe medirse. |
| Fallos y reintentos | Sin política de reinicio documentada; errores de publicación no verificados. | Excepción propagada y reintentos del runtime sin límite con backoff de 5 a 60 s. | Evitar un avance deliberado tras fallo de archivo o publicación, a costa de bloquear la partición; requiere alertas y operación. |
| Eventos inválidos | Se descartaban sin copia. | Se archivan y se registra error; la invocación finaliza sin enviarlos. | Permitir revisión en QAS sin bloquear toda la partición. Su reprocesamiento y posición respecto a los eventos siguientes no están resueltos. |
| Observabilidad | `print()` de cuerpo, partición y tópico; podía indicar éxito sin confirmación. | Logs de error y ruta del blob; éxito solo tras confirmación del broker, sin imprimir el cuerpo. | Facilitar diagnóstico sin exponer payloads en logs. No se crean métricas ni alertas automáticamente. |
| Dependencias e infraestructura | Dockerfile y manifiesto Mosquitto del paquete. | `requirements.txt`, `host.json` y `.funcignore`; no se despliegan broker ni recursos Azure. | La plataforma, red, broker y controles de operación deben aprovisionarse y validarse por separado. |

## Configuración

Usar recursos **de pruebas aislados**: Event Hub, grupo consumidor, Storage,
broker y suscriptores. El contenedor Blob debe existir antes de ejecutar. No
compartir el grupo de consumidores ni los checkpoints con el conector existente.
El archivo de checkpoints y el archivo de eventos cumplen funciones distintas;
pueden usar cuentas separadas.

| Ajuste | Uso |
|---|---|
| `FUNCTIONS_WORKER_RUNTIME` | `python`. |
| `AzureWebJobsStorage__accountName` | Nombre de la cuenta del host para checkpoints y otros usos del runtime; configuración de identidad para Azure público. |
| `EventHubConnection__fullyQualifiedNamespace` | Namespace de Event Hubs, sin cadena de conexión. |
| `EVENTHUB_NAME` | Nombre del Event Hub de pruebas. |
| `EVENTHUB_CONSUMER_GROUP` | Grupo dedicado de pruebas, creado previamente. |
| `ARCHIVE_ACCOUNT_URL` | URL HTTPS de la cuenta Blob de archivo, sin credenciales ni parámetros. |
| `ARCHIVE_CONTAINER` | Contenedor existente para el archivo. |
| `ALLOW_QAS_PUBLICATION` | Debe ser exactamente `true`; sin él, la función falla antes de archivar o publicar. No verifica el aislamiento. |
| `MQTT_BROKER` | Host del broker de pruebas. |
| `MQTT_PORT` | Puerto TLS; por defecto `8883`. |
| `MQTT_USERNAME`, `MQTT_PASSWORD` | Credenciales del broker, ambas juntas, si se usa autenticación por usuario. |
| `MQTT_CLIENT_CERT`, `MQTT_CLIENT_KEY` | Rutas del certificado y clave cliente, ambas juntas, si se usa mTLS. Se pueden usar junto con usuario y contraseña. |
| `MQTT_CA_CERT` | Opcional: ruta del certificado de la CA de pruebas; si no se define se usan las CA del sistema. |

Se requiere usuario/contraseña o certificado/clave cliente. Las rutas deben
existir en el entorno donde corre la función. TLS no tiene opción de
desactivación. Guardar credenciales en un almacén seguro y usar referencias de
Key Vault cuando corresponda; no subir archivos con secretos o claves al repo.

En Azure, habilitar identidad administrada para la Function App y conceder
`Azure Event Hubs Data Receiver` sobre el Event Hub de pruebas y
`Storage Blob Data Contributor` sobre el contenedor de archivo. El host necesita
permisos para `AzureWebJobsStorage`, por ejemplo `Storage Blob Data Owner` para
los checkpoints; otros servicios y permisos pueden ser necesarios según la
configuración del host y el plan. Validar RBAC, DNS, rutas privadas, firewall y
acceso a Event Hubs, Storage y broker. La escritura usa
`DefaultAzureCredential`: en Azure normalmente usará la identidad administrada;
su cadena puede escoger otras credenciales configuradas. Para una identidad
asignada por el usuario configurar el cliente de identidad para el SDK y para
cada conexión del host según la documentación oficial. Revisar la selección de
identidad efectiva antes de cualquier despliegue.

## Ejecución local con servicios de pruebas

Se necesitan Python 3.11, Azure Functions Core Tools v4, conectividad con los
servicios aislados y credenciales locales con los permisos anteriores. Desde
PowerShell:

```powershell
cd ifix-connector-functions
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python -m unittest discover -s tests -v
```

Crear `local.settings.json` **localmente**, con `IsEncrypted: false` y un
objeto `Values` que contenga los ajustes de la tabla. Este archivo está
ignorado por Git y puede contener credenciales: protegerlo, no compartirlo y no
poner valores reales en el repositorio. La identidad local debe poder acceder a
los recursos de prueba; `DefaultAzureCredential` puede usar, por ejemplo, una
sesión de Azure CLI. Después de verificar que todos los destinos son aislados:

```powershell
func start
```

Enviar un evento de prueba al Event Hub y verificar tanto el blob original
como la publicación en un suscriptor del broker de pruebas. Comprobar también
un JSON inválido y la interrupción del broker y de Storage. Las pruebas
unitarias no sustituyen esta prueba integrada. No se incluyen credenciales,
infraestructura ni datos reales.

## Límites y decisiones antes de producción

- **Tiempo y orden:** `Fecha`, zona horaria, semántica y reloj de origen no
  están confirmados. No hay secuencia confiable por equipo ni política aprobada
  para datos atrasados o desordenados. El código no los detecta ni los filtra;
  podría publicar datos antiguos como si fueran actuales. Event Grid no garantiza
  el orden y Event Hubs solo ordena dentro de una partición. El archivo, los
  reintentos y el handshake TLS agregan latencia. Debe medirse de extremo a
  extremo y acordarse la acción segura con los proveedores.
- **Sin pérdida:** el archivo cubre solo eventos recibidos y guardados con éxito.
  Una caída prolongada puede superar la retención de Event Hubs; también pueden
  fallar tramos anteriores o posteriores, el almacenamiento o la recuperación.
  No se garantiza entrega a iFix, ni que cada evento pueda recuperarse.
- **Duplicados:** un reinicio o un fallo después de PUBACK y antes del checkpoint
  puede republicar. Cada intento crea otro blob; el ID del blob es aleatorio, no
  es identidad estable del evento. `offset` y `sequence_number` no son únicos
  globalmente y `partition_key` no es el ID de partición. No hay deduplicación.
- **Bloqueo y retención:** los reintentos indefinidos detienen el progreso de
  la partición ante una falla persistente; los eventos posteriores pueden
  vencer. Si se cambia a reintentos finitos, el checkpoint puede avanzar después
  del último fallo. Las repeticiones crean blobs adicionales y pueden aumentar
  costos. Definir alerta, atención, capacidad, retención y procedimiento de
  recuperación; no volver a enviar ciegamente información crítica.
- **Archivo:** no guarda un estado durable de entrega ni tiene índice de fallos,
  reconciliación ni herramienta de replay. Se registran rutas en logs; estos
  requieren retención y alertas. Proteger los cuerpos como datos sensibles,
  configurar acceso mínimo, cifrado, retención/borrado y recuperación del
  almacenamiento; medir costo y duración de cada escritura.
- **Operación:** configurar Application Insights y alertas para errores,
  archivado, desconexión MQTT, antigüedad de eventos y ausencia por equipo,
  con umbrales coherentes con envíos de 21–30 s. No usar 20 s como umbral
  universal de ausencia. Definir RTO/RPO y validar carga, reinicios, pérdida de
  red, recuperación, escalado y disponibilidad de broker y VMs.
- **Despliegue:** validar los límites del plan Flex Consumption, configuración
  real del trigger, identidad, checkpoint, red, cliente MQTT de iFix, QoS,
  sesión y confirmación de procesamiento con los proveedores. Esta carpeta no
  crea recursos ni implementa alta disponibilidad.

## Referencias

- [Trigger de Event Hubs](https://learn.microsoft.com/azure/azure-functions/functions-bindings-event-hubs-trigger)
- [Reintentos y checkpoints](https://learn.microsoft.com/azure/azure-functions/functions-bindings-error-pages)
- [Conexiones basadas en identidad](https://learn.microsoft.com/azure/azure-functions/functions-reference#configure-an-identity-based-connection)
- [Esquema de eventos MQTT de Event Grid](https://learn.microsoft.com/azure/event-grid/mqtt-routing-event-schema)
- [Entrega y reintentos de Event Grid](https://learn.microsoft.com/azure/event-grid/namespace-delivery-retry)
