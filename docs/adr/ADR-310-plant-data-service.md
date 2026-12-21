# ADR-310: Servicio `plant-data` en ASP.NET Core (.NET 10 Minimal APIs + OpenAPI)

- **Estado:** Aceptado
- **Fecha:** 2026-12-21
- **Fase:** F3

## Contexto

Se necesita un servicio backend desacoplado del gateway de borde que consuma el Unified Namespace (Sparkplug B), persista en el historian, calcule estados de máquina y OEE por línea/turno, y exponga una API HTTP estable para Grafana, el futuro motor de diagnóstico (G2) y órdenes por condición (G1 en F4).

## Decisión

Construir **`G3.PlantData`** como servicio **ASP.NET Core (.NET 10 LTS)** con:
1. **Suscriptor UNS en segundo plano (`UnsHistorianSubscriber : BackgroundService`):** se suscribe a `spBv1.0/#`, descubre métricas y metadatos (`Isa95Path`, `Unit`, `G1AssetCode`) desde `NBIRTH`/`DBIRTH`, procesa tanto `DDATA` en vivo como `is_historical = true`, escribe idempotentemente al historian y alimenta al `MachineStateTracker`.
2. **Minimal APIs + OpenAPI (`/openapi/v1.json`):** contrato explícito versionado bajo `/v1/`:
   - `GET /v1/oee?line=&from=&to=&granularity=shift|hour`
   - `GET /v1/machines/{id}/states?from=&to=`
   - `GET /v1/tags/{path}/samples?from=&to=&agg=avg|min|max|last&bucket=1m`
   - `GET /v1/losses?line=&from=&to=` (seis grandes pérdidas)
3. **Motor OEE determinista en `G3.Historian`:** clasificación explícita de `RUNNING`, `IDLE`, `PLANNED_STOP`, `UNPLANNED_STOP` y `MICROSTOP` (< umbral configurable), calendario de turnos/paros planeados y seis grandes pérdidas, validado contra escenarios *golden* y pruebas de invariantes (`OEE ∈ [0, 1]` y suma de tiempos = tiempo calendario).

## Consecuencias

- **Positivas:** Contrato OpenAPI listo para G2 y el servidor MCP de F6, separación limpia entre borde (`G3.Gateway`) y capa de planta (`G3.PlantData`), y pruebas de integración HTTP rápidas con `WebApplicationFactory`.
- **Costos:** Requiere mantener sincronizada la semántica de estados entre el simulador, el gateway y `plant-data`.
