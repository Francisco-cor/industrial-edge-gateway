# ADR-308: Store-and-forward persistente en SQLite WAL

- **Estado:** Aceptado
- **Fecha:** 2026-12-21
- **Fase:** F2

## Contexto

En entornos industriales la red entre planta y broker central sufre microcortes y caídas de minutos u horas. Una cola únicamente en memoria (`Channel<Sample>`) pierde datos ante cortes prolongados o reinicios del gateway.

## Decisión

Implementar una cola persistente local en disco (`G3.StoreAndForward`) respaldada por **SQLite en modo WAL** (`PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL;`):
1. **Límite explícito de disco y política de descarte:** configuración de `maxDiskBytes` (y opcional `maxRows`). Al acercarse al límite, se descartan en lote las muestras más antiguas de menor prioridad (`Low`, luego `Normal`) y **nunca se descartan alarmas (`Alarm`)**. Cada descarte incrementa una métrica observable (`DiskEvictions`) y el gateway continúa operando sin caer.
2. **Reenvío ordenado y regulado al reconectar:** al restablecerse la conexión MQTT y publicarse `NBIRTH`/`DBIRTH`, un *drain worker* reenvía las muestras almacenadas en orden estricto por tag con la bandera Sparkplug **`is_historical = true`**, aplicando *rate limiting* (`maxDrainSamplesPerSecond`) para no saturar el broker ni bloquear la telemetría viva.
3. **Deduplicación determinista:** cada muestra persiste `(tag_path, source_ts_ms, tag_seq)` y lo adjunta en las propiedades Sparkplug para detectar duplicados tras reconexiones QoS 1.

## Consecuencias

- **Positivas:** Cero pérdida de datos durante cortes de red de horas o reinicios del proceso; cero dependencias externas (un solo archivo SQLite WAL en el disco del borde); excelente velocidad de escritura en lotes (> 100 000 muestras/s).
- **Costos:** Requiere monitorear uso de disco y profundidad de cola (expuestos como métricas Sparkplug del Edge Node en F2 y OpenTelemetry en F5).
