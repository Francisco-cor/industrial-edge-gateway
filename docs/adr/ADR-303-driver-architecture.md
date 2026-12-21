# ADR-303: Arquitectura de drivers (`ITagSource`), Workers y Channels acotados

- **Estado:** Aceptado
- **Fecha:** 2026-12-21
- **Fase:** F1

## Contexto

El gateway debe leer múltiples PLCs heterogéneos (OPC UA y Modbus TCP) de forma concurrente, tolerar desconexiones sin afectar otras fuentes, evitar agotar memoria cuando el broker MQTT no responde y garantizar por diseño que el gateway **nunca escribe** en los PLCs.

## Decisión

1. **Abstracción `ITagSource`:** cada protocolo implementa `ITagSource` con un ciclo de vida explícito (`ConnectAsync`, `ReadSamplesAsync` / `RunAsync` hacia un `ChannelWriter<Sample>`, `GetHealth`).
2. **`OpcUaSource` (suscripción, no polling):** crea una `Subscription` y `MonitoredItems` por tag con intervalo de muestreo y *deadband* absoluto configurables. Recrea la sesión y las suscripciones automáticamente ante caídas del servidor OPC UA (< 10 s).
3. **`ModbusSource` (polling con agrupación contigua):** un planificador (`RegisterBatchPlanner`) agrupa registros del mismo `FunctionCode` (`FC03` Holding / `FC04` Input) y `UnitId` en lecturas contiguas (hasta 120 registros por trama, tolerando huecos pequeños configurables) para minimizar peticiones TCP y carga en el PLC.
4. **Solo lectura por diseño:** `ModbusTcpReadOnlyClient` solo implementa códigos de función de lectura (`0x03` y `0x04`); no existe código de escritura compilado. `OpcUaSource` nunca invoca `WriteAsync`.
5. **Concurrencia aislada y *backpressure*:** un `Worker` dedicado por fuente escribe en un `System.Threading.Channels.Channel<Sample>` **acotado** (`BoundedChannelOptions`). Un `MqttPublisherWorker` consume del canal, aplica escalado/deadband/secuencia y publica al broker.
6. **Fidelidad temporal y de calidad:** toda muestra conserva `Quality` (`Good`, `Uncertain`, `Bad`), `SourceTimestamp` (reloj del PLC/servidor) y `ServerTimestamp` (reloj del gateway al recibir la muestra), además de una secuencia monótona por tag (`Seq`).

## Consecuencias

- **Positivas:** Aislamiento de fallas entre PLCs, memoria acotada bajo sobrecarga, baja carga de red sobre Modbus, transición natural hacia store-and-forward (F2) simplemente sustituyendo/envolviendo el consumidor del canal.
- **Costos:** Mayor complejidad inicial frente a un bucle secuencial simple (F0).
