# G3 · Conectividad industrial, historian y OEE

Gateway de borde industrial y plataforma de datos de planta en **C# / .NET 10 LTS** con drivers conectables para **OPC UA** (suscripciones con `MonitoredItems`) y **Modbus TCP** (solo lectura, con agrupación contigua), **Unified Namespace sobre Eclipse Sparkplug B v3.0 (Protobuf + ISA-95)**, **store-and-forward persistente en SQLite WAL**, **historian TimescaleDB / SQLite con agregados continuos y compresión columnar**, **motor OEE con estados de máquina y seis grandes pérdidas**, API **ASP.NET Core (`plant-data`) + OpenAPI** y dashboard **Grafana**.

> Plan maestro completo por fases (F0–F6): [G3_conectividad_industrial.md](G3_conectividad_industrial.md).

---

## Estado actual

| Fase | Estado | Tag / Entregable |
|---|---|---|
| **F0 · Universitario** | Completada | `v0.0-university` — [`src/F0.ModbusConsole`](src/F0.ModbusConsole) |
| **F1 · Drivers y configuración** | Completada | `v0.1-f1-drivers` — Drivers OPC UA y Modbus tras `ITagSource`, simulador determinista OPC UA/Modbus, YAML + JSON Schema + hot reload, MQTT JSON, 500 tags p95 = 51.2 ms, CI Linux/Windows |
| **F2 · UNS Sparkplug B y store-and-forward** | Completada | `v0.2-f2-sparkplug-uns` — Sparkplug B Protobuf v3.0 (`NBIRTH`/`DBIRTH`/`DDATA`/`NDEATH` LWT/`NCMD` Rebirth/`STATE`), ISA-95, cola SQLite WAL que nunca evicta alarmas, [reporte corte 1 h (1.8 M muestras, 0 pérdidas)](docs/reports/f2-outage-report.md) |
| **F3 · Historian y OEE** | Completada | `v0.3-f3-historian-oee` — Historian TimescaleDB (hypertables, `samples_1m`, compresión 12.3×/55.2×, retención) + adaptador embebido SQLite, motor OEE (5 *golden* ±0.01 pts + 200 propiedades), API `G3.PlantData` + OpenAPI + suscriptor UNS, consulta 1 día × 500 tags = 137.1 ms, dashboard Grafana y [reporte F3](docs/reports/f3-historian-oee-report.md) |
| **F4–F6** | Pendiente | Mantenimiento por condición → G1/G2, hardening IEC 62443 y soak 72 h, companion specs + servidor MCP |

---

## Arquitectura (F1 + F2 + F3)

```text
  [PlantOpcUaServer]  ──(MonitoredItems)──▶ OpcUaSource  ─┐
                                                           ├──▶ G3.Gateway ──▶ [SQLite WAL S&F] ──▶ Sparkplug B UNS (MQTT)
  [PlantModbusServer] ──(FC03/04 batches)─▶ ModbusSource ─┘      (YAML + JSON Schema hot reload)            │
                                                                                                            ▼
                                                                                     G3.PlantData (ASP.NET Core .NET 10)
                                                                                     ├── UnsHistorianSubscriber (spBv1.0/#)
                                                                                     ├── Historian (TimescaleDB / SQLite WAL + samples_1m)
                                                                                     ├── OEE Engine + MachineStateResolver + SixBigLosses
                                                                                     └── Minimal APIs (/v1/oee, /v1/machines/{id}/states,
                                                                                                       /v1/tags/{path}/samples, /v1/losses,
                                                                                                       /openapi/v1.json) ──▶ Grafana
```

### Proyectos

- [`src/F0.ModbusConsole`](src/F0.ModbusConsole) — Consola mínima de F0 (`v0.0-university`).
- [`src/G3.Core`](src/G3.Core) — Modelos (`TagDefinition`, `Sample`, `SampleQuality`, `SamplePriority`), `ITagSource`, `SampleProcessor`, `SampleDeduplicator` y configuración YAML + JSON Schema con *hot reload*.
- [`src/G3.Drivers.OpcUa`](src/G3.Drivers.OpcUa) — Driver OPC UA (`OPCFoundation.NetStandard.Opc.Ua.Client`) con `MonitoredItems` y recreación automática de sesión/suscripción.
- [`src/G3.Drivers.Modbus`](src/G3.Drivers.Modbus) — Cliente Modbus TCP estrictamente **solo lectura** (`FC03`/`FC04`) + `RegisterBatchPlanner` + reconexión automática.
- [`src/G3.Mqtt`](src/G3.Mqtt) — Publicador MQTT JSON de F1.
- [`src/G3.Sparkplug`](src/G3.Sparkplug) — Eclipse Sparkplug B v3.0 Protobuf (`sparkplug_b.proto`), mapeo ISA-95 → UNS y máquina de estados completa del Edge Node.
- [`src/G3.StoreAndForward`](src/G3.StoreAndForward) — Cola persistente SQLite WAL con protección estricta de alarmas y drenado regulado (`is_historical = true`).
- [`src/G3.Historian`](src/G3.Historian) — Motor OEE (`OeeCalculator`, `MachineStateResolver`, `ShiftCalendar`, `SixBigLosses`), `TimescaleHistorianRepository` (`Npgsql`), `SqliteHistorianRepository` (bloques horarios de agregados 1 m) y `ColumnarChunkCompressor`.
- [`src/G3.PlantData`](src/G3.PlantData) — Servicio ASP.NET Core (.NET 10 Minimal APIs + OpenAPI) suscrito al UNS.
- [`src/G3.Simulator`](src/G3.Simulator) — Simulador determinista de 3 inyectoras con servidores reales OPC UA, Modbus TCP y broker MQTT embebido opcional.
- [`src/G3.Gateway`](src/G3.Gateway) — Host `.NET 10` (`BackgroundService`) que orquesta drivers, recarga en caliente, Sparkplug B UNS y store-and-forward.
- [`tests/G3.Tests`](tests/G3.Tests) — Suite `xUnit` (**32 pruebas**): unitarias, reconexión OPC UA/Modbus, benchmark 500 tags, conformidad Sparkplug B, corte TCP real, 5 *golden* + 200 propiedades OEE, agregados continuos ante datos tardíos, consulta 500 tags/día `< 500 ms` y pruebas HTTP/UNS de `plant-data`.

### ADRs, esquemas y reportes

- ADRs F1: [ADR-301](docs/adr/ADR-301-dotnet-10-lts.md) · [ADR-302](docs/adr/ADR-302-opc-ua-stack-licensing.md) · [ADR-303](docs/adr/ADR-303-driver-architecture.md) · [ADR-304](docs/adr/ADR-304-declarative-yaml-config.md)
- ADRs F2: [ADR-305](docs/adr/ADR-305-sparkplug-b-over-mqtt.md) · [ADR-306](docs/adr/ADR-306-isa95-namespace-hierarchy.md) · [ADR-307](docs/adr/ADR-307-mqtt-broker-and-qos.md) · [ADR-308](docs/adr/ADR-308-store-and-forward-sqlite-wal.md)
- ADRs F3: [ADR-309 (TimescaleDB)](docs/adr/ADR-309-timescaledb-historian.md) · [ADR-310 (`plant-data`)](docs/adr/ADR-310-plant-data-service.md)
- Infraestructura: [Esquema TimescaleDB](infra/timescaledb/001_timescale_schema.sql) · [Dashboard Grafana Línea 1](infra/grafana/dashboards/g3-line-oee.json) · [Docker Compose](infra/docker-compose.yml)
- Reportes medidos: [Reporte F2 (corte de 1 h)](docs/reports/f2-outage-report.md) · [Reporte F3 (historian, compresión y OEE)](docs/reports/f3-historian-oee-report.md)

---

## Ejecución local

1. **Compilar y ejecutar las 32 pruebas:**
   ```bash
   dotnet build G3.slnx --configuration Release
   dotnet test G3.slnx --configuration Release
   ```

2. **Reproducir benchmarks de F2 y F3:**
   ```bash
   dotnet run --project src/G3.Gateway --configuration Release -- --benchmark-f2-outage
   dotnet run --project src/G3.PlantData --configuration Release -- --benchmark-f3-historian
   ```

3. **Ejecutar el flujo completo en vivo (sin Docker):**
   - Terminal 1 (Simulador OPC UA + Modbus + MQTT embebido):
     ```bash
     dotnet run --project src/G3.Simulator -- --with-mqtt --seed 42 --time-scale 10
     ```
   - Terminal 2 (Gateway Sparkplug B + Store-and-Forward):
     ```bash
     dotnet run --project src/G3.Gateway -- --config config/gateway.yaml --schema config/gateway.schema.json
     ```
   - Terminal 3 (API `plant-data` + OpenAPI suscrita al UNS):
     ```bash
     dotnet run --project src/G3.PlantData -- --Uns:Enabled=true
     ```
   *(Con Docker: `docker compose -f infra/docker-compose.yml up -d` levanta Mosquitto + Toxiproxy + TimescaleDB + Grafana en `http://127.0.0.1:3000`.)*
