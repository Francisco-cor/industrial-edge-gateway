# G3 · Conectividad industrial, historian y OEE — plan por fases

C# / .NET 10 LTS · OPC UA · Modbus TCP · MQTT + Sparkplug B · TimescaleDB · integración con G1 y G2
Versión 1 · 2026-12-11 · Antes "N1" en `cv/proyectos_nuevos.md`. Se construye después de G1 F3 y G2 F2.

---

## 0. Encuadre

**Qué es.** Un gateway de borde que lee PLCs por OPC UA y Modbus TCP, publica en un Unified Namespace (MQTT + Sparkplug B, jerarquía ISA-95), no pierde datos cuando se cae la red, guarda series de tiempo en un historian, calcula OEE por máquina y abre órdenes en G1 cuando se cumple una condición (horas de uso, vibración, temperatura). Le pasa a G2 la ventana de telemetría para que el diagnóstico tenga datos, no solo texto.

**A quién le habla.** Plantas y proveedores de MES/SCADA en México (Lennox, Vertiv, Ford Sight pedían OPC UA, MQTT, MES, historians, OEE, mantenimiento predictivo), integradores industriales y nearshore .NET (Globant, Nexaminds). Aquí entra C# con razón de ser: es el stack de referencia de OPC UA en Windows de planta.

**Supuestos.** 25 h/semana. **No hay planta real**: todo corre contra simuladores y un PLC de laboratorio barato; el piloto de G1, si existe, se vuelve opcionalmente el primer sitio. El gateway es **solo lectura** por diseño (ver seguridad).

**Por qué es valioso ahora.** El patrón dominante en IIoT a finales de 2026 es el Unified Namespace sobre MQTT con OPC UA en el borde del equipo; casi ningún candidato backend llega con eso más tu formación en mecatrónica.

**Escalera de nivel.**

| Fase | Nivel | Semanas | Entregable visible |
|---|---|---|---|
| F0 | Universitario | 0.5 | Consola que lee un registro Modbus e imprime |
| F1 | Junior sólido | 2 | Drivers OPC UA y Modbus tras una abstracción, configuración declarativa, MQTT JSON |
| F2 | Mid | 2 | Sparkplug B + UNS ISA-95 + store-and-forward probado con cortes de red |
| F3 | Mid+ | 2 | Historian, OEE correcto con estados de máquina, dashboards |
| F4 | SDE II fuerte | 2 | Mantenimiento por condición → órdenes en G1, telemetría a G2 |
| F5 | Senior | 2.5 | Borde de producción: aprovisionamiento con certificados, actualizaciones firmadas, prueba de 72 h |
| F6 | Senior+ | 3 | Modelos semánticos (companion specs), multi-sitio, contratos de datos, servidor MCP de datos de planta |

Total ~14 semanas.

---

## Laboratorio (sin planta real)

| Pieza | Opción | Costo aprox. |
|---|---|---|
| PLC simulado OPC UA | Simulador propio en .NET (servidor OPC UA con física simple) + Prosys OPC UA Simulation Server (gratis) | 0 |
| PLC Modbus | OpenPLC Runtime en una Raspberry Pi o en contenedor, programado en IEC 61131-3 | 0–USD 80 |
| Hardware de campo (opcional pero vende) | ESP32 o Arduino con Modbus RTU→TCP, un sensor de vibración (acelerómetro) y uno de temperatura en un motor pequeño | USD 30–60 |
| Gateway de borde | Mini PC o Raspberry Pi 5 de tu homelab, Linux; y una VM Windows para probar como servicio de Windows | 0 (ya lo tienes) |
| Fallas físicas | Desbalancear el motor con un tornillo, tapar ventilación: fallas reales medibles | ~0 |

**El simulador propio es parte del proyecto, no un accesorio.** Modela 3 máquinas de una línea de inyección: ciclos, paros planeados, microparos, scrap, y degradación gradual de un rodamiento (vibración RMS que sube con ruido) y de una bomba (temperatura y corriente). Semilla fija para reproducir escenarios en pruebas.

---

## F0 · Universitario (0.5 semana)

Consola .NET que lee 10 registros de OpenPLC por Modbus cada segundo y los imprime. Sin reconexión, sin configuración. Tag `v0.0-university`.

---

## F1 · Drivers y configuración (2 semanas) — junior sólido

### ADRs
- **ADR-301 .NET 10 LTS, no .NET 8.** .NET 8 y 9 quedaron sin soporte el 10 de noviembre de 2026; .NET 10 tiene soporte hasta noviembre de 2028. Un gateway que vive años en planta no puede nacer fuera de soporte.
- **ADR-302 Stack OPC UA: OPC Foundation UA-.NETStandard.** Es la implementación de referencia. **Licencia:** GPLv2 para no miembros (RCL solo para miembros de la OPC Foundation). Para un repo público de portafolio es aceptable; si algún día se vende cerrado, la ruta es membresía o SDK comercial (Unified Automation, Softing). Documentarlo es en sí una señal de seniority.
- **ADR-303 Arquitectura de drivers:** interfaz `ITagSource` con implementaciones `OpcUaSource` (suscripciones con `MonitoredItems`, no polling) y `ModbusSource` (polling agrupando registros contiguos para minimizar peticiones). Un `Worker Service` (`BackgroundService`) por fuente, canales (`System.Threading.Channels`) acotados entre lectura y publicación.
- **ADR-304 Configuración declarativa** en YAML validado con JSON Schema: fuentes, tags, escalado (raw → ingeniería), unidades, deadband, mapeo a ruta ISA-95 y a `asset_code` de G1. Recarga en caliente sin reiniciar.

### Modelo de tags
```
Tag { path: "acme/laguna/moldeo/linea1/iny01/motor/vibracion_rms", source, address, dataType,
      scale {rawMin, rawMax, engMin, engMax}, unit: "mm/s", deadband, samplingMs, g1AssetCode }
Sample { tagPath, value, quality[GOOD|UNCERTAIN|BAD], sourceTimestamp, serverTimestamp, seq }
```
La calidad y la diferencia entre `sourceTimestamp` y `serverTimestamp` se conservan siempre: perderlas es el error clásico.

### Pruebas y CI
xUnit; simulador OPC UA y OpenPLC en Testcontainers; pruebas de reconexión (matar el servidor OPC UA y verificar que la suscripción se recrea); analizadores de Roslyn con warnings como errores, nullable habilitado; GitHub Actions en Linux y Windows.

### Criterios de salida
- 500 tags de 2 fuentes publicados a MQTT (JSON simple todavía) con latencia p95 < 200 ms en el lab.
- Reconexión automática a OPC UA y Modbus en < 10 s, 0 excepciones no controladas en 1 h de fallas aleatorias.

**Viñeta (EN).** *Built a .NET 10 edge gateway with pluggable OPC UA (subscription-based) and Modbus TCP drivers, schema-validated tag configuration with engineering-unit scaling, and automatic reconnection.*

**Preguntas.**
- ¿Suscripción OPC UA o polling? ¿Qué es un deadband?
- ¿Qué diferencia hay entre el timestamp de la fuente y el del servidor, y por qué importa?
- ¿Qué licencia tiene tu stack OPC UA y qué implica?
- ¿Por qué no .NET 8?

---

## F2 · Unified Namespace y store-and-forward (2 semanas) — mid

### ADRs
- **ADR-305 Sparkplug B sobre MQTT** en lugar de JSON libre: payload Protobuf, certificados `NBIRTH`/`DBIRTH` con el catálogo de métricas, `NDEATH` como Last Will, números de secuencia, *rebirth* bajo pedido, y `STATE` del host primario. *Por qué:* estado explícito del dispositivo y descubrimiento de métricas; es lo que esperan los SCADA modernos. *Costo:* Protobuf y la máquina de estados de Sparkplug no son triviales; hay que implementarlos bien.
- **ADR-306 Jerarquía ISA-95** en el namespace: `empresa/sitio/área/línea/celda`. Los nombres de grupo y nodo de Sparkplug se derivan de ahí.
- **ADR-307 Broker:** Mosquitto en el borde para desarrollo; en la nube, AWS IoT Core (autenticación X.509 por dispositivo, sin servidores que operar) o un broker con clúster en ECS. Revisa la licencia vigente del broker antes de elegir; algunos cambiaron de licencia recientemente.
- **ADR-308 Store-and-forward:** cola local en disco (SQLite en modo WAL) con límite de tamaño y política explícita al llenarse (descartar lo más viejo de baja prioridad, nunca alarmas). Al reconectar: reenvío en orden por tag con bandera `is_historical` de Sparkplug, a velocidad limitada para no tumbar al broker.

### Pruebas
- **Corte de red con Toxiproxy:** 1 h sin conexión con 500 tags a 1 Hz → 0 muestras perdidas, orden preservado por tag, duplicados detectables por `(tag, sourceTimestamp, seq)`.
- Disco lleno: el gateway sigue leyendo, aplica la política y emite una métrica, no se cae.
- Conformidad Sparkplug: pruebas de la máquina de estados (birth antes de data, rebirth, death al cortar).

### Criterios de salida
- Reporte publicado del corte de 1 h: muestras generadas vs. recibidas, tiempo de drenado, uso de disco.
- Cliente Sparkplug de terceros (por ejemplo, la vista MQTT de Ignition Maker o MQTT Explorer) descubre las métricas solo con los birth certificates.

**Viñeta (EN).** *Implemented a Sparkplug B Unified Namespace (ISA-95 hierarchy, birth/death certificates, sequence tracking) with disk-backed store-and-forward; a one-hour network outage at [X] tags/s lost zero samples and drained in [X] min.*

**Preguntas.**
- ¿Por qué Sparkplug y no JSON en MQTT?
- ¿QoS 1 o 2? ¿Qué pasa con el orden y los duplicados?
- ¿Qué haces cuando el disco del gateway se llena?
- Explícame el Last Will y el estado del host primario.

---

## F3 · Historian y OEE (2 semanas) — mid+

### ADRs
- **ADR-309 Historian: TimescaleDB** (hypertables, agregados continuos, compresión, retención por política). *Alternativas:* PostgreSQL con particiones nativas (funciona en RDS, sin compresión columnar), InfluxDB 3, QuestDB. *Por qué:* SQL completo y el mismo PostgreSQL que ya dominas en G1/G2. *Costo:* no está en RDS; corre autoadministrado (en el borde y en una tarea en la nube) y algunas funciones están bajo la Timescale License, que permite usarlas pero no ofrecerlas como base de datos en la nube.
- **ADR-310 Servicio `plant-data`** en ASP.NET Core (.NET 10) suscrito al UNS: escribe al historian, calcula OEE, expone API. Minimal APIs + OpenAPI.

### OEE bien hecho
- Estados por máquina desde tags: `RUNNING`, `IDLE`, `PLANNED_STOP`, `UNPLANNED_STOP`, `MICROSTOP` (paro < umbral configurable), con transiciones registradas.
- Disponibilidad = tiempo en marcha / tiempo planeado de producción. Rendimiento = (tiempo de ciclo ideal × piezas totales) / tiempo en marcha. Calidad = piezas buenas / piezas totales. OEE = producto de los tres.
- Calendario de turnos y paros planeados por línea. Las seis grandes pérdidas clasificadas.
- Pruebas con escenarios del simulador con OEE conocido de antemano (golden), más pruebas de propiedades: OEE ∈ [0, 1] y suma de tiempos = tiempo calendario.

### API
```
GET /v1/oee?line=&from=&to=&granularity=shift|hour
GET /v1/machines/{id}/states?from=&to=
GET /v1/tags/{path}/samples?from=&to=&agg=avg|min|max|last&bucket=1m
GET /v1/losses?line=&from=&to=     (seis grandes pérdidas)
```

### Criterios de salida
- OEE calculado coincide con el golden de 5 escenarios a ±0.5 puntos.
- Consulta de un día a 1 min para 500 tags en < 500 ms (agregados continuos).
- Compresión medida y publicada (MB/día por 1 000 tags antes y después).
- Dashboard Grafana de línea: OEE por turno, paros principales, tendencias.

**Viñeta (EN).** *Built a TimescaleDB historian and an OEE engine with explicit machine-state tracking (planned, unplanned, micro-stops) validated against golden scenarios; [X]× compression and sub-second queries over [X] tags.*

**Preguntas.**
- ¿Cómo calculas OEE y cuál es el error más común?
- ¿Qué es un microparo y dónde pones el umbral?
- ¿Por qué TimescaleDB y no InfluxDB? ¿Qué implica su licencia?
- ¿Cómo manejas datos que llegan tarde (store-and-forward) en un agregado?

---

## F4 · Mantenimiento por condición → G1 y G2 (2 semanas) — SDE II fuerte

### Reglas de condición
- Tipos: umbral con duración (vibración RMS > 7.1 mm/s por 10 min), tasa de cambio, contador de uso (cada 500 h de marcha → preventivo por medidor en G1), combinación (temperatura alta **y** corriente alta).
- **Histéresis** y estado de condición (`INACTIVE → PENDING → ACTIVE → CLEARED`) para no abrir 40 órdenes por un valor que oscila.
- **ADR-311 Dónde se evalúa:** en el borde (sigue funcionando sin nube, latencia baja); la creación de la orden en G1 se hace desde `plant-data` al recibir el evento de condición, con idempotencia por `condition_id`.

### Integración
- `plant-data` → G1: `POST /api/v1/work-orders` con `Idempotency-Key = condition_id`, tipo `CORRECTIVE` o `INSPECTION`, prioridad por criticidad del activo; y `POST /api/v1/meters/{id}/readings` para horas de marcha (activa los preventivos por medidor de G1).
- G1 → G2: el evento `WorkOrderCreated` incluye `telemetry_ref` (activo, ventana, tags). G2 llama `GET /v1/tags/.../samples` para traer los últimos 30 min y los resume (estadísticos, no datos crudos) en el contexto del diagnóstico. **Así G2 pasa de "lo que dice el manual" a "lo que dice el manual más lo que está haciendo la máquina".**
- Cuenta de servicio en Keycloak con scopes `workorders:write`, `meters:write`; tenant desde el token.

### Criterios de salida
- Escenario de rodamiento degradándose en el simulador: orden en G1 en < 2 min desde que se cumple la condición, exactamente una.
- Valor oscilando alrededor del umbral por 1 h: 0 órdenes duplicadas.
- Diagnóstico de G2 con y sin telemetría sobre los 20 escenarios de falla: top-3 publicado en ambos casos.

**Viñeta (EN).** *Closed the loop from PLC to work order: edge condition rules with hysteresis open exactly one idempotent work order in the maintenance platform and feed live telemetry into the AI diagnosis, lifting top-3 accuracy from [X]% to [X]%.*

**Preguntas.**
- ¿Cómo evitas una avalancha de órdenes por una señal ruidosa?
- ¿Reglas en el borde o en la nube?
- ¿Cómo pruebas un sistema que depende de una máquina física?
- ¿Por qué resumir la telemetría antes de dársela al LLM?

---

## F5 · Borde de producción (2.5 semanas) — senior

### Alcance
- **Aprovisionamiento:** cada gateway con identidad X.509 propia (AWS IoT Core o CA propia), rotación de certificados, registro en un inventario de flota.
- **Despliegue:** contenedor en Linux con systemd o Docker; servicio de Windows para plantas Windows; binario self-contained. Actualizaciones firmadas (cosign para imágenes, Authenticode o firma propia para binarios) con rollback automático si el health check falla.
- **Configuración remota versionada:** cambios de tags como PR a un repo de configuración, validados en CI, desplegados por gateway con confirmación.
- **Observabilidad del gateway:** OpenTelemetry .NET con métricas de tags/s, profundidad de cola, edad de la muestra más vieja en cola, reconexiones, calidad BAD por fuente. Alertas: gateway sin heartbeat, cola creciendo, fuente en BAD.
- **Prueba de 72 h (soak):** memoria y handles estables, 0 pérdidas, con cortes de red y reinicios de PLC aleatorios cada hora.
- **Rendimiento:** tags/s sostenidos por núcleo en Raspberry Pi 5 y en mini PC, publicados.

### Seguridad del gateway (IEC 62443 como marco)
- **Solo lectura por diseño:** el código de escritura a PLC no se compila en el build de producción; si algún día existe, va detrás de una lista blanca explícita, firmada y auditada. Un gateway de monitoreo que puede escribir en un PLC es un riesgo de seguridad física.
- OPC UA con `SignAndEncrypt` y lista de certificados de confianza; `SecurityMode None` rechazado en producción.
- Modbus no tiene seguridad: el gateway vive en la zona OT; solo conexiones salientes hacia la nube (ningún puerto entrante), a través de un conduit definido (DMZ industrial).
- Secretos y llaves fuera del disco en claro (DPAPI en Windows, TPM o archivos con permisos estrictos en Linux).
- SBOM, escaneo de dependencias, imagen mínima, usuario sin privilegios.

### Criterios de salida
- Soak de 72 h publicado con gráficas.
- Actualización firmada desplegada a 3 gateways (uno Windows) y rollback ejercitado.
- Documento de zonas y conduits del laboratorio con el gateway ubicado.

**Viñeta (EN).** *Hardened the gateway for plant deployment: X.509 device identity, signed updates with automatic rollback on Linux and Windows, read-only-by-design OT access, and a 72-hour soak test with zero data loss under injected faults.*

**Preguntas.**
- ¿Cómo actualizas 50 gateways sin mandar a nadie a la planta?
- ¿Por qué tu gateway no puede escribir en el PLC?
- ¿Qué es una zona y un conduit en IEC 62443?
- ¿Qué medirías para saber que un gateway está sano?

---

## F6 · Senior+ (3 semanas)

- **Semántica:** mapear al menos una máquina a un companion specification de OPC UA (por ejemplo, OPC UA for Machinery o el de moldeo por inyección EUROMAP) y comparar con tags planos: qué se gana en portabilidad entre fabricantes.
- **Multi-sitio:** dos "plantas" simuladas con UNS federado; contratos de datos (esquema, unidades, dueño, frecuencia) por tópico, validados en CI; catálogo de datos de planta.
- **Servidor MCP de datos de planta** (solo lectura): `get_oee`, `get_machine_states`, `get_tag_trend`, con OAuth y scopes por sitio. Los proveedores industriales están adoptando MCP; esto conecta G3 con G2 y con cualquier agente.
- **Puente a streaming:** publicar el UNS a Kafka o Redpanda como entrada del futuro N3 (mantenimiento predictivo), sin construir N3 aquí.
- **Artículo:** "De un PLC a una orden de trabajo: Sparkplug B, OEE y mantenimiento por condición en .NET 10".

**Viñeta (EN).** *Extended the platform to multi-site with a federated Unified Namespace, data contracts per topic, an OPC UA companion-spec model, and a read-only MCP server exposing plant KPIs to AI agents.*

**Preguntas.**
- ¿Qué es un Unified Namespace y qué no es?
- ¿Qué ganas con un companion spec frente a tags propietarios?
- ¿Cómo gobiernas los datos de 2 plantas con nombres distintos para lo mismo?
- ¿Cuándo usarías Kafka en planta?

---

## Integración con G1, G2 y G4

| Con | Qué fluye | Contrato |
|---|---|---|
| G1 | Órdenes por condición, lecturas de medidores (horas de marcha) | OpenAPI de G1, Idempotency-Key = `condition_id`, cuenta de servicio |
| G1 | Mapeo tag ↔ activo | `g1AssetCode` en la configuración; validado contra `GET /assets` en CI de configuración |
| G2 | Ventana de telemetría para diagnóstico | API de `plant-data`, scope `telemetry:read`, solo resúmenes |
| G4 | El tráfico del gateway es parte de lo que G4 monitorea | Cualquier escritura Modbus/OPC UA originada por el gateway es una alerta de G4: prueba cruzada de "solo lectura" |

---

## Riesgos

| Riesgo | Mitigación |
|---|---|
| Todo es simulado y se nota | Hardware barato con fallas físicas reales (motor desbalanceado); escenarios reproducibles publicados |
| Licencia GPLv2 del stack OPC UA | Repo público; ADR con la ruta comercial |
| Alcance de Sparkplug subestimado | Implementar solo el perfil de nodo de borde; usar un host de terceros para validar |
| TimescaleDB no administrado | Respaldos y restauración ensayados; plan B PostgreSQL con particiones |
| Gateway que escribe en planta por error | Escritura fuera del build de producción; G4 lo vigila |
| Dispersión con G1/G2 sin terminar | No empezar G3 antes de G1 F3 y G2 F2 |

---

## Fuentes revisadas (últimos 6 meses donde aplica)
- Fin de soporte de .NET 8 y 9 (10 nov 2026) y .NET 10 LTS — https://devblogs.microsoft.com/dotnet/dotnet-8-9-end-of-support/
- Panorama IIoT Q4 2026: UNS, Sparkplug B, OPC UA, MCP en proveedores industriales (oct 2026) — https://www.kai-waehner.de/blog/2026/10/12/industrial-iot-landscape-q4-2026-the-plant-floor-is-becoming-software/
- Licencias de stacks OPC UA, RCL vs GPLv2 (sep–dic 2026) — https://industrialmonitordirect.com/blogs/knowledgebase/opc-ua-stack-sdk-licensing-explained-rcl-vs-gplv2 · https://opcfoundation.github.io/UA-.NETStandard
- Sparkplug B y OPC UA en el borde — https://blog.opto22.com/optoblog/sparking-data-discussions-at-the-edge-with-mqtt-sparkplug-b-and-opc-ua
