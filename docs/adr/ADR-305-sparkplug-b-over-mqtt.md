# ADR-305: Sparkplug B sobre MQTT en lugar de JSON libre

- **Estado:** Aceptado
- **Fecha:** 2026-12-21
- **Fase:** F2

## Contexto

En F1 el gateway publicaba JSON plano en tópicos libres (`g3/v1/raw/{tagPath}`). Aunque es útil para pruebas rápidas, el JSON libre carece de:
- Estado explícito de vida del nodo y de cada máquina (`ONLINE` / `OFFLINE`).
- Descubrimiento automático del catálogo de métricas, tipos de datos y unidades por un SCADA o historian.
- Semántica estándar para reenvío histórico tras cortes de red (`is_historical`).
- Compacidad en enlaces de planta o celulares.

## Decisión

Adoptar **Eclipse Sparkplug B v3.0 sobre MQTT** (`spBv1.0/{group_id}/{message_type}/{edge_node_id}[/{device_id}]`) con payload **Protocol Buffers** (`sparkplug_b.proto`):
1. **`NDEATH` como MQTT Last Will (LWT):** lleva el `bdSeq` de la sesión para que el broker notifique de inmediato cualquier caída abrupta del gateway.
2. **`NBIRTH` y `DBIRTH`:** al conectar (y tras recibir `STATE=ONLINE` del host primario cuando esté configurado), el nodo publica `NBIRTH` (`seq=0`, mismo `bdSeq`, `Node Control/Rebirth`, diagnósticos del gateway) seguido de un `DBIRTH` por cada máquina/celda ISA-95 con su catálogo completo de métricas, alias numéricos, tipos, unidades y `g1AssetCode`.
3. **Invariante Birth antes de Data:** ningún `DDATA`/`NDATA` se publica antes de completar `NBIRTH`/`DBIRTH`.
4. **Secuencias y *Rebirth* bajo pedido:** `seq` monótono `0..255` por sesión; suscripción a `NCMD` para ejecutar *Rebirth* inmediato cuando `Node Control/Rebirth = true`.
5. **Host primario (`STATE`):** suscripción a `spBv1.0/STATE/{primaryHostId}` (soporta formato JSON v3.0 y texto v2.2); mientras el host primario está `OFFLINE`, las muestras se desvían a la cola de store-and-forward.

Se mantiene el publicador JSON de F1 como modo opcional (`mqtt.protocol: json`) para depuración o pruebas ligeras; el modo de producción es `mqtt.protocol: sparkplugb`.

## Consecuencias

- **Positivas:** Descubrimiento automático inmediato en Ignition Maker, MQTT Explorer y plataformas SCADA modernas; detección inequívoca de desconexiones; reducción significativa de ancho de banda con Protobuf y alias.
- **Costos:** Máquina de estados más exigente (`bdSeq`, `seq`, `STATE`, `NCMD` rebirth) y compilación de `.proto`, cubiertos mediante pruebas de conformidad en `G3.Tests`.
