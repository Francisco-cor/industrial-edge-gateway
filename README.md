# G3 · Conectividad industrial, historian y OEE

Gateway de borde industrial en **C# / .NET 10 LTS** con drivers conectables para **OPC UA** (suscripciones con `MonitoredItems`) y **Modbus TCP** (solo lectura, con agrupación contigua de registros), configuración declarativa en YAML validada con JSON Schema y recarga en caliente, simulador determinista de línea de inyección y publicación sobre MQTT.

> Plan maestro completo por fases (F0–F6): [G3_conectividad_industrial.md](G3_conectividad_industrial.md).

---

## Estado actual

| Fase | Estado | Tag / Entregable |
|---|---|---|
| **F0 · Universitario** | Completada | Tag `v0.0-university` — [`src/F0.ModbusConsole`](src/F0.ModbusConsole) |
| **F1 · Drivers y configuración** | Completada | Drivers OPC UA y Modbus tras `ITagSource`, simulador determinista OPC UA/Modbus, YAML + JSON Schema + hot reload, MQTT JSON, pruebas xUnit y CI Linux/Windows |
| **F2–F6** | Pendiente | Sparkplug B + UNS + Store-and-forward, Historian TimescaleDB + OEE, integración G1/G2, hardening IEC 62443, MCP |

---

## Arquitectura (F1)

```text
  [PlantOpcUaServer]  ──(MonitoredItems)──▶ OpcUaSource  ─┐
                                                           ├──▶ Channel<Sample> (acotado) ──▶ SampleProcessor (escala, deadband, seq) ──▶ MqttJsonPublisher (JSON)
  [PlantModbusServer] ──(FC03/04 batches)─▶ ModbusSource ─┘
                                                           ▲
                                      GatewayConfigWatcher (gateway.yaml + gateway.schema.json, hot reload)
```

### Proyectos

- [`src/F0.ModbusConsole`](src/F0.ModbusConsole) — Consola mínima de F0 (`v0.0-university`).
- [`src/G3.Core`](src/G3.Core) — Modelos (`TagDefinition`, `Sample`, `SampleQuality`), `ITagSource`, `SampleProcessor` (escalado lineal, *deadband*, preservación de `Quality`, `SourceTimestamp` y `ServerTimestamp`, secuencia monótona por tag) y `GatewayConfigLoader` / `GatewayConfigWatcher` (YAML + JSON Schema + *hot reload*).
- [`src/G3.Drivers.OpcUa`](src/G3.Drivers.OpcUa) — Driver OPC UA basado en `OPCFoundation.NetStandard.Opc.Ua.Client` usando suscripciones `MonitoredItems` con `DataChangeFilter` y recreación automática de sesión/suscripción ante caídas.
- [`src/G3.Drivers.Modbus`](src/G3.Drivers.Modbus) — Cliente Modbus TCP estrictamente **solo lectura** (`FC03`/`FC04`) + `RegisterBatchPlanner` (agrupación contigua hasta 120 registros) + reconexión automática.
- [`src/G3.Mqtt`](src/G3.Mqtt) — Publicador MQTT JSON (`MQTTnet`) con reconexión automática.
- [`src/G3.Simulator`](src/G3.Simulator) — Simulador determinista de 3 inyectoras (`iny01` con degradación de rodamiento, `iny02` con degradación de bomba hidráulica, `iny03` sana), ciclos, paros planeados, microparos y scrap; expone servidores OPC UA y Modbus TCP reales (+ broker MQTT embebido opcional `--with-mqtt`).
- [`src/G3.Gateway`](src/G3.Gateway) — Host `.NET 10` (`BackgroundService`) con un worker aislado por fuente, canal acotado y recarga en caliente.
- [`tests/G3.Tests`](tests/G3.Tests) — Suite `xUnit` (unitarias, integración OPC UA/Modbus, reconexión automática < 10 s y benchmark de 500 tags desde 2 fuentes con p95 < 200 ms).

### ADRs

- [ADR-301: .NET 10 LTS](docs/adr/ADR-301-dotnet-10-lts.md)
- [ADR-302: Stack OPC UA y licenciamiento (GPLv2 vs RCL)](docs/adr/ADR-302-opc-ua-stack-licensing.md)
- [ADR-303: Arquitectura de drivers, Workers y Channels acotados](docs/adr/ADR-303-driver-architecture.md)
- [ADR-304: Configuración declarativa YAML + JSON Schema + hot reload](docs/adr/ADR-304-declarative-yaml-config.md)

---

## Ejecución local (sin Docker requerido)

1. **Compilar y ejecutar todas las pruebas:**
   ```bash
   dotnet build G3.slnx --configuration Release
   dotnet test G3.slnx --configuration Release
   ```

2. **Arrancar el simulador de planta (OPC UA + Modbus TCP + broker MQTT embebido):**
   ```bash
   dotnet run --project src/G3.Simulator -- --with-mqtt --seed 42 --time-scale 10
   ```
   *(Alternativamente, si tienes Docker, puedes levantar Mosquitto con `docker compose -f infra/docker-compose.yml up -d`.)*

3. **Arrancar el gateway en otra terminal:**
   ```bash
   dotnet run --project src/G3.Gateway -- --config config/gateway.yaml --schema config/gateway.schema.json
   ```
