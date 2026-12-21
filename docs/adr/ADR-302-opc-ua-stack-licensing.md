# ADR-302: Stack OPC UA — OPC Foundation UA-.NETStandard y modelo de licenciamiento

- **Estado:** Aceptado
- **Fecha:** 2026-12-21
- **Fase:** F1

## Contexto

Necesitamos un cliente OPC UA robusto con soporte completo para suscripciones (`MonitoredItems`), *deadband*, certificados X.509 (`SignAndEncrypt` para F5), y un servidor OPC UA para el simulador determinista de planta.

## Decisión

Usar la implementación oficial de referencia **`OPCFoundation.NetStandard.Opc.Ua`** (`Client`, `Server`, `Configuration` — rama estable `1.5.x`).

### Análisis de licencia (crítico para producción)

`UA-.NETStandard` usa licenciamiento dual:
1. **RCL (Reciprocal Community License):** disponible únicamente para miembros corporativos de la OPC Foundation.
2. **GPLv2:** aplica para cualquier no-miembro.

Para este repositorio público de portafolio / código abierto, **GPLv2 es aceptable**.

### Ruta comercial si el producto se cierra

Si en el futuro G3 se distribuyera como software propietario cerrado, existen dos rutas claras sin cambiar el resto de la arquitectura (gracias a `ITagSource` de ADR-303):
1. Obtener membresía corporativa en la OPC Foundation (habilitando RCL), o
2. Reemplazar únicamente el proyecto `G3.Drivers.OpcUa` por un SDK comercial con licencia propietaria (por ejemplo, **Unified Automation .NET SDK** o **Softing dataFEED OPC UA .NET SDK**).

## Consecuencias

- **Positivas:** Conformidad de referencia con la especificación OPC UA, soporte completo de suscripciones, seguridad y *companion specs* (F6).
- **Costos:** Restricción copyleft (GPLv2) mientras no exista membresía OPC Foundation; aislada estrictamente al ensamblado `G3.Drivers.OpcUa` (y `G3.Simulator`).
