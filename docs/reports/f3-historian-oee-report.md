# F3 · Reporte de Historian, Compresión y OEE

- **Fecha:** 2026-12-21
- **Entorno:** Apple Silicon (`osx-arm64`), .NET 10.0.405 LTS (`Release`)
- **Comando reproducible:**
  ```bash
  dotnet run --project src/G3.PlantData --configuration Release -- --benchmark-f3-historian
  ```

---

## 1. Rendimiento de consultas con agregados continuos

Escenario: **1 día completo (1 440 minutos) × 500 tags = 720 000 buckets de 1 minuto** consultados sobre bloques continuos `samples_1m` (5 corridas cronometradas tras *warm-up*).

| Métrica | Resultado medido | Criterio F3 |
|---|---:|---|
| Buckets devueltos (500 tags × 1 440 min) | **720 000** | 720 000 |
| Tiempo de carga inicial de agregados 1 m | **419 ms** | — |
| Latencia de consulta **mediana** | **137.1 ms** | **< 500 ms** |
| Latencia mínima / máxima | **88.7 ms / 139.8 ms** | < 500 ms |

---

## 2. Compresión columnar (MB/día por 1 000 tags a 1 Hz)

Escenario: telemetría industrial realista a 1 Hz (40 % contadores de piezas + 60 % sensores analógicos con deriva y ruido de 2 decimales) sobre 1 000 tags (600 000 puntos medidos por segmento de 10 min, escalados linealmente a 24 h = 86 400 000 muestras/día) usando `ColumnarChunkCompressor` (*delta-of-delta* en timestamps, *delta* en secuencias, XOR IEEE-754 estilo Gorilla y compresión Brotli, equivalente al modelo columnar de TimescaleDB en `infra/timescaledb/001_timescale_schema.sql`).

| Representación | Volumen diario (1 000 tags @ 1 Hz) | Factor de compresión |
|---|---:|---:|
| Heap SQL sin comprimir (`~112 B/fila` con cabeceras e índices) | **9 228.5 MiB/día** (`9.01 GiB/día`) | 1.0× |
| Estructura binaria compacta (`25 B/muestra`) | **2 059.9 MiB/día** (`2.01 GiB/día`) | 4.5× |
| **Chunk columnar comprimido (sin pérdida)** | **167.3 MiB/día** | **12.3×** vs binario / **55.2×** vs heap SQL |

La descompresión sin pérdida bit a bit queda verificada automáticamente en `HistorianTests.ColumnarChunkCompressorRoundTripsLosslesslyWithHighCompressionRatio`.

---

## 3. Validación OEE (escenarios *golden* + propiedades)

Verificados en `tests/G3.Tests/OeeGoldenAndPropertyTests.cs`:

| Escenario *golden* | OEE esperado | Desviación medida | Estado |
|---|---:|---:|---|
| 1. Turno clase mundial (8 h, 30 min paro planeado, 15 min falla, 4 100 buenas / 50 scrap) | `91.11 %` | `< 0.01 pts` | Pass (±0.5 pts) |
| 2. Turno con 10 microparos de 45 s (`< 120 s` → `MICROSTOP`) + 1 falla de 15 min | `91.67 %` | `< 0.01 pts` | Pass (±0.5 pts) |
| 3. Pérdida de velocidad (ciclo 10 s vs ideal 8 s) + scrap y rechazos de arranque | `72.00 %` | `< 0.01 pts` | Pass (±0.5 pts) |
| 4. Ventana 100 % en mantenimiento planeado (`PlannedStop`) | `0.00 %` | `0.00 pts` | Pass |
| 5. Agregación ponderada de línea multi-máquina (`iny01` + `iny02` + `iny03`) | `82.00 %` | `< 0.01 pts` | Pass (±0.5 pts) |
| **Propiedades aleatorias (200 escenarios)** | `OEE ∈ [0, 1]` y `Σ estados = calendario` | 0 violaciones | Pass |

---

## 4. Dashboard Grafana y API `plant-data`

- **Dashboard provisionado:** [`infra/grafana/dashboards/g3-line-oee.json`](../../infra/grafana/dashboards/g3-line-oee.json) (Disponibilidad, Calidad, Paros principales por máquina, Línea de tiempo de estados, Vibración RMS de `iny01` y Temperatura/Corriente de bomba `iny02`).
- **API ASP.NET Core (.NET 10 Minimal APIs + OpenAPI `/openapi/v1.json`):** verificada vía `WebApplicationFactory` y flujo completo Sparkplug B UNS → `UnsHistorianSubscriber` → endpoints HTTP en `PlantDataApiTests`.
