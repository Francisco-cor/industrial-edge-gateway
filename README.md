# G3 · Conectividad industrial, historian y OEE

Gateway de borde industrial en **C# / .NET 10 LTS** con drivers conectables para **OPC UA** (suscripciones con `MonitoredItems`) y **Modbus TCP** (solo lectura, con agrupación contigua de registros), **Unified Namespace sobre Eclipse Sparkplug B v3.0 (Protobuf + jerarquía ISA-95)**, **store-and-forward persistente en SQLite WAL**, configuración declarativa en YAML validada con JSON Schema y recarga en caliente, y simulador determinista de línea de inyección.

> Plan maestro completo por fases (F0–F6): [G3_conectividad_industrial.md](G3_conectividad_industrial.md).

---

## Estado actual

| Fase | Estado | Tag / Entregable |
|---|---|---|
| **F0 · Universitario** | Completada | `v0.0-university` — [`src/F0.ModbusConsole`](src/F0.ModbusConsole) |
| **F1 · Drivers y configuración** | Completada | `v0.1-f1-drivers` — Drivers OPC UA y Modbus tras `ITagSource`, simulador determinista OPC UA/Modbus, YAML + JSON Schema + hot reload, MQTT JSON, pruebas xUnit (500 tags, p95 = 51.2 ms) y CI Linux/Windows |
| **F2 · UNS Sparkplug B y store-and-forward** | Completada | `v0.2-f2-sparkplug-uns` — Sparkplug B Protobuf v3.0 (`NBIRTH`/`DBIRTH`/`DDATA`/`NDEATH` LWT/`NCMD` Rebirth/`STATE`), jerarquía ISA-95, cola persistente SQLite WAL con prioridad y protección de alarmas, y [reporte de corte de 1 h](docs/reports/f2-outage-report.md) |
| **F3–F6** | Pendiente | Historian TimescaleDB + motor OEE, mantenimiento por condición → G1/G2, hardening IEC 62443 y soak 72 h, companion specs + MCP |

---

## Arquitectura (F1 + F2)

```text
  [PlantOpcUaServer]  ──(MonitoredItems)──▶ OpcUaSource  ─┐
                                                           ├──▶ Channel<Sample> ──▶ SampleProcessor ──▶ EdgeGatewayEngine
  [PlantModbusServer] ──(FC03/04 batches)─▶ ModbusSource ─┘      (acotado)          (escala, deadband,     │        │
                                                           ▲                         prioridad, seq)       │        ▼ (si offline / drenando)
                              GatewayConfigWatcher (YAML + JSON Schema, hot reload)                        │   [SQLite WAL Queue]
                                                                                                           │   (evicción Low/Normal;
                                                                                                           │    NUNCA borra Alarm)
                                                                                                           ▼        │ (drain regulado, is_historical=true)
                                                                                                 SparkplugEdgeNodePublisher (Protobuf)
                                                                                                 spBv1.0/{enterprise.site.area}/{TYPE}/{line}[/{cell}]
```

### Proyectos

- [`src/F0.ModbusConsole`](src/F0.ModbusConsole) — Consola mínima de F0 (`v0.0-university`).
- [`src/G3.Core`](src/G3.Core) — Modelos (`TagDefinition`, `Sample`, `SampleQuality`, `SamplePriority`), `ITagSource`, `SampleProcessor`, `SampleDeduplicator` `(tagPath, sourceTimestamp, seq)` y `GatewayConfigLoader` / `GatewayConfigWatcher` (YAML + JSON Schema + *hot reload*).
- [`src/G3.Drivers.OpcUa`](src/G3.Drivers.OpcUa) — Driver OPC UA (`OPCFoundation.NetStandard.Opc.Ua.Client`) con `MonitoredItems`, `DataChangeFilter` y recreación automática de sesión/suscripción.
- [`src/G3.Drivers.Modbus`](src/G3.Drivers.Modbus) — Cliente Modbus TCP estrictamente **solo lectura** (`FC03`/`FC04`) + `RegisterBatchPlanner` (agrupación contigua) + reconexión automática.
- [`src/G3.Mqtt`](src/G3.Mqtt) — Publicador MQTT JSON de F1 (`mqtt.protocol: json`).
- [`src/G3.Sparkplug`](src/G3.Sparkplug) — Implementación **Eclipse Sparkplug B v3.0 Protobuf** (`sparkplug_b.proto`), mapeo determinista ISA-95 → UNS (`Isa95NamespaceMapper`) y máquina de estados completa (`NBIRTH`, `DBIRTH`, `DDATA`, `NDATA`, `NDEATH` LWT, `NCMD` Rebirth, `STATE` del host primario).
- [`src/G3.StoreAndForward`](src/G3.StoreAndForward) — Cola local persistente en **SQLite WAL** (`SqliteSampleStore`) con límite de disco/filas, política explícita de evicción que **nunca descarta alarmas**, y drenado regulado (`StoreAndForwardDrainer`) con `is_historical = true`.
- [`src/G3.Simulator`](src/G3.Simulator) — Simulador determinista de 3 inyectoras (`iny01` rodamiento degradándose, `iny02` bomba degradándose, `iny03` sana) con servidores reales OPC UA, Modbus TCP y broker MQTT embebido opcional (`--with-mqtt`).
- [`src/G3.Gateway`](src/G3.Gateway) — Host `.NET 10` (`BackgroundService`) que orquesta drivers, recarga en caliente, Sparkplug B UNS y store-and-forward.
- [`tests/G3.Tests`](tests/G3.Tests) — Suite `xUnit` (**21 pruebas**): unitarias, reconexión OPC UA/Modbus < 10 s, benchmark 500 tags (< 200 ms p95), conformidad Sparkplug B, política de disco lleno y cortes TCP reales con `TcpFaultProxy`.

### ADRs y reportes

- [ADR-301: .NET 10 LTS](docs/adr/ADR-301-dotnet-10-lts.md)
- [ADR-302: Stack OPC UA y licenciamiento (GPLv2 vs RCL)](docs/adr/ADR-302-opc-ua-stack-licensing.md)
- [ADR-303: Arquitectura de drivers, Workers y Channels acotados](docs/adr/ADR-303-driver-architecture.md)
- [ADR-304: Configuración declarativa YAML + JSON Schema + hot reload](docs/adr/ADR-304-declarative-yaml-config.md)
- [ADR-305: Sparkplug B sobre MQTT](docs/adr/ADR-305-sparkplug-b-over-mqtt.md)
- [ADR-306: Jerarquía ISA-95 en el Unified Namespace](docs/adr/ADR-306-isa95-namespace-hierarchy.md)
- [ADR-307: Broker MQTT (borde/nube) y QoS 1](docs/adr/ADR-307-mqtt-broker-and-qos.md)
- [ADR-308: Store-and-forward en SQLite WAL](docs/adr/ADR-308-store-and-forward-sqlite-wal.md)
- [Reporte F2: Corte de red de 1 h (500 tags @ 1 Hz = 1.8 M muestras, 0 pérdidas)](docs/reports/f2-outage-report.md)

---

## Ejecución local (sin Docker requerido)

1. **Compilar y ejecutar las 21 pruebas:**
   ```bash
   dotnet build G3.slnx --configuration Release
   dotnet test G3.slnx --configuration Release
   ```

2. **Reproducir el benchmark de corte de red de 1 hora (1 800 000 muestras):**
   ```bash
   dotnet run --project src/G3.Gateway --configuration Release -- --benchmark-f2-outage
   ```

3. **Arrancar el simulador de planta (OPC UA + Modbus TCP + broker MQTT embebido):**
   ```bash
   dotnet run --project src/G3.Simulator -- --with-mqtt --seed 42 --time-scale 10
   ```
   *(Con Docker: `docker compose -f infra/docker-compose.yml up -d` levanta Mosquitto + Toxiproxy.)*

4. **Arrancar el gateway en otra terminal (modo Sparkplug B + Store-and-Forward):**
   ```bash
   dotnet run --project src/G3.Gateway -- --config config/gateway.yaml --schema config/gateway.schema.json
   ```
