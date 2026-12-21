# F2 · Reporte de corte de red de 1 hora (500 tags a 1 Hz)

- **Fecha:** 2026-12-21
- **Entorno:** Apple Silicon (`osx-arm64`), .NET 10.0.405 LTS (`Release`), SQLite en modo `WAL` (`PRAGMA synchronous = NORMAL`)
- **Comando reproducible:**
  ```bash
  dotnet run --project src/G3.Gateway --configuration Release -- --benchmark-f2-outage
  ```

---

## Escenario probado

Simulación del volumen íntegro de un corte de red de **1 hora (3 600 s)** con **500 tags a 1 Hz** (10 celdas ISA-95 × 50 tags, 25 tags de prioridad `Alarm` + 475 de prioridad `Normal`) persistidos en `G3.StoreAndForward` (`SqliteSampleStore`) y drenados a través de `StoreAndForwardDrainer` con serialización y decodificación completa de **Eclipse Sparkplug B v3.0 Protobuf** (`is_historical = true`, alias numéricos y propiedades `Quality`, `Unit`, `G1AssetCode`, `ServerTimestamp`, `TagSeq`, `Isa95Path`).

---

## Resultados medidos

| Métrica | Resultado medido | Criterio F2 |
|---|---:|---|
| Modo de journal SQLite | `WAL` | SQLite WAL |
| Muestras generadas (500 tags × 3 600 s) | **1 800 000** | 1 800 000 |
| Muestras encoladas al cierre del corte | **1 800 000** | 100 % |
| Muestras recibidas y verificadas al drenar | **1 800 000** | **0 pérdidas** |
| Muestras perdidas | **0** | 0 |
| Muestras con bandera `is_historical = true` | **1 800 000 (100 %)** | 100 % |
| Tags fuera de orden por secuencia | **0** | Orden preservado por tag |
| Velocidad de escritura a SQLite WAL | **330 233 muestras/s** (`5.45 s`) | > 500 muestras/s |
| Tiempo de drenado (límite 50 000 muestras/s) | **42.25 s** (`42 600 muestras/s`) | Regulado sin saturar broker |
| Tiempo de drenado proyectado a 5 000 muestras/s (`gateway.yaml`) | **~6.0 min** | Regulado para broker de planta |
| Uso pico de disco SQLite (`db + wal + shm`) | **209.49 MiB** (`122.0 B/muestra`) | Cabe en límite por defecto `256 MiB` |
| Tráfico Sparkplug B Protobuf transmitido | **337.71 MiB** (`196.7 B/muestra`) | Con alias + metadatos completos |

---

## Pruebas complementarias ejecutadas en `G3.Tests`

1. **Corte TCP real en vivo (`TcpFaultProxy`, equivalente a Toxiproxy en CI):** corte abrupto con `TCP RST` mientras el PLC Modbus sigue produciendo; verificación de publicación automática de `NDEATH` (Last Will con `bdSeq` coincidente), 0 pérdidas, orden secuencial continuo sin huecos por tag, bandera `is_historical = true` en muestras drenadas y detección de duplicados QoS 1 por `(tagPath, sourceTimestamp, seq)` (`StoreAndForwardTests.NetworkOutageViaFaultProxyPreservesZeroLossOrderHistoricalFlagAndDedup`).
2. **Política de disco lleno:** límite estricto de `12 KiB` / `100` filas saturado con muestras `Low` tras encolar 20 muestras `Alarm`; se evictan primero las `Low` más antiguas, se emite la métrica `StoreAndForward/DiskEvictions`, el gateway nunca cae y **20/20 alarmas sobreviven intactas** (`StoreAndForwardTests.UsesSqliteWalAndDiskFullPolicyEvictsOldestLowPriorityWhileNeverDroppingAlarms`).
3. **Conformidad Sparkplug B y descubrimiento de terceros:** cliente suscriptor independiente (`spBv1.0/#`, análogo a Ignition Maker / MQTT Explorer) descubre el catálogo completo de métricas únicamente a partir de `NBIRTH`/`DBIRTH`, valida *Birth-before-Data*, dispara `NCMD` `Node Control/Rebirth`, y verifica el control por estado `STATE` (`ONLINE`/`OFFLINE`) del host primario (`SparkplugConformanceTests`).
