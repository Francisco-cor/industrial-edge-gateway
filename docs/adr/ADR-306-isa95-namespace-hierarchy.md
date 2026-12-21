# ADR-306: Jerarquía ISA-95 en el Unified Namespace (UNS)

- **Estado:** Aceptado
- **Fecha:** 2026-12-21
- **Fase:** F2

## Contexto

Para escalar de una línea a múltiples áreas y plantas sin colisiones de nombres ni mapeos manuales en cada consumidor, todos los tópicos y métricas deben seguir una taxonomía industrial estándar.

## Decisión

Adoptar la jerarquía **ISA-95** de 5 niveles en la ruta de cada tag:

```text
{empresa}/{sitio}/{área}/{línea}/{celda}/{métrica...}
Ejemplo: acme/laguna/moldeo/linea1/iny01/motor/vibracion_rms
```

La proyección al namespace Sparkplug B (`spBv1.0/{group_id}/{message_type}/{edge_node_id}/{device_id}`) se deriva determinísticamente desde la ruta ISA-95:
- **`group_id`:** `{empresa}.{sitio}.{área}` → `acme.laguna.moldeo`
- **`edge_node_id`:** `{línea}` (o `{línea}.{gatewayId}` cuando existan varios gateways en la misma línea) → `linea1`
- **`device_id`:** `{celda}` → `iny01`
- **`metric.name`:** `{métrica...}` → `motor/vibracion_rms`

## Consecuencias

- **Positivas:** Un único `gateway.yaml` define tanto la taxonomía ISA-95 como el árbol Sparkplug B; cualquier cliente UNS puede suscribirse por planta (`spBv1.0/acme.laguna.#`), por línea o por máquina sin acoplarse a direcciones OPC UA/Modbus.
- **Costos:** Las rutas de tags deben cumplir estrictamente el patrón ISA-95 (validado ya en `gateway.schema.json`).
