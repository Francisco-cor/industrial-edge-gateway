# ADR-304: Configuración declarativa en YAML validada con JSON Schema y recarga en caliente

- **Estado:** Aceptado
- **Fecha:** 2026-12-21
- **Fase:** F1

## Contexto

En planta, los ingenieros de automatización agregan tags, ajustan rangos de sensores o modifican *deadbands* con frecuencia. Recompilar o reiniciar manualmente el servicio por cada cambio introduce ventanas de pérdida de datos y riesgo de errores de tipeo silenciosos.

## Decisión

1. **Formato declarativo YAML** (`config/gateway.yaml`) definiendo:
   - Configuración del gateway (capacidad del canal, broker MQTT, prefijo de tópicos).
   - Lista de fuentes (`opcua` y `modbus`) con sus parámetros de conexión y reconexión.
   - Lista de tags mapeados a rutas ISA-95 (`empresa/sitio/área/línea/celda/...`), dirección del protocolo, tipo de dato, escalado lineal (`rawMin..rawMax` → `engMin..engMax`), unidad, `deadband`, `samplingMs` y referencia `g1AssetCode` para la futura integración con G1.
2. **Validación estricta con JSON Schema** (`config/gateway.schema.json`, Draft 2020-12 vía `JsonSchema.Net`) + validaciones semánticas de dominio (rutas ISA-95 únicas, referencias de `source` existentes, `rawMin != rawMax`, etc.).
3. **Recarga en caliente (*hot reload*) sin reiniciar el proceso:** `GatewayConfigWatcher` observa cambios en el archivo YAML con *debounce*. Si la nueva configuración falla la validación de esquema o de dominio, se rechaza con log detallado y el gateway sigue operando con la última configuración válida (*last known good*).

## Consecuencias

- **Positivas:** Errores de configuración detectados antes de tocar los drivers, versionable en Git y validable en CI (base para configuración remota en F5).
- **Costos:** Requiere mantener sincronizados el JSON Schema y los modelos C#, lo cual queda cubierto por pruebas unitarias en `G3.Tests`.
