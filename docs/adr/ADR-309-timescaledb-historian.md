# ADR-309: Historian en TimescaleDB (hypertables, agregados continuos, compresión y retención)

- **Estado:** Aceptado
- **Fecha:** 2026-12-21
- **Fase:** F3

## Contexto

El historian debe almacenar series de tiempo industriales de cientos o miles de tags (500–1 000+ tags a 1 Hz ≈ 43–86 millones de muestras/día), responder consultas de un día a resolución de 1 minuto en `< 500 ms`, soportar compresión columnar para retención económica, y tolerar datos que llegan tarde tras cortes de red (*store-and-forward* de F2).

## Decisión

Usar **TimescaleDB sobre PostgreSQL 17** como historian principal (`infra/timescaledb/001_timescale_schema.sql` + `TimescaleHistorianRepository`), complementado con un adaptador embebido en **SQLite WAL** (`SqliteHistorianRepository`) tras la misma interfaz `IHistorianRepository` para desarrollo local sin Docker y CI determinista.

### Diseño del esquema TimescaleDB
1. **Hypertable `samples`:** particionada por `source_ts` en chunks de 1 día, con clave única `(tag_path, source_ts, seq)` para garantizar idempotencia frente a duplicados QoS 1 y reenvíos históricos.
2. **Agregados continuos (`samples_1m`):** vista materializada continua (`time_bucket('1 minute', source_ts)`) con `avg`, `min`, `max`, `last(value_num, source_ts)` y `count`. Su política de refresco cubre ventanas retrospectivas (7 días) para recalcular automáticamente cualquier dato que llegue tarde vía *store-and-forward*.
3. **Compresión columnar:** `compress_segmentby = 'tag_path'`, `compress_orderby = 'source_ts DESC'`, política automática a partir de 1 día (`delta-of-delta` en timestamps + Gorilla/Simple8b en valores).
4. **Retención por política:** datos crudos retenidos 90 días; agregados de 1 minuto retenidos 2 años.

### Alternativas evaluadas y modelo de licencia
- **PostgreSQL con particiones nativas (Plan B):** funciona en AWS RDS administrado, pero sin compresión columnar ni agregados continuos nativos.
- **InfluxDB 3 / QuestDB:** excelente ingesta, pero agregan un motor distinto al stack PostgreSQL ya operado en G1/G2 y pierden joins SQL directos con tablas de turnos, estados de máquina y activos.
- **Licencia TimescaleDB:** TimescaleDB no corre en AWS RDS (se autoadministra en el borde o en ECS/EC2 con respaldos y restauración ensayados). Las funciones avanzadas (compresión, agregados continuos, retención) están bajo la *Timescale License*, que permite usarlas libremente en operación propia y productos internos, pero prohíbe ofrecer TimescaleDB como servicio gestionado de base de datos en la nube (DBaaS).

## Consecuencias

- **Positivas:** SQL completo compatible con Grafana y con G1/G2, consultas sub-segundo sobre 500 tags/día mediante `samples_1m`, compresión alta y manejo limpio de datos tardíos.
- **Costos:** Operación autoadministrada de TimescaleDB (mitigada con esquema declarativo en `infra/timescaledb/` y plan B en PostgreSQL particionado).
