# ADR-301: .NET 10 LTS como plataforma del gateway de borde

- **Estado:** Aceptado
- **Fecha:** 2026-12-21
- **Fase:** F1

## Contexto

Un gateway industrial que opera en planta (Linux en mini PC / Raspberry Pi 5 o servicio de Windows en equipos de línea) debe mantenerse durante años con parches de seguridad y soporte oficial.

.NET 8 (LTS anterior) y .NET 9 (STS) llegaron al fin de soporte el 10 de noviembre de 2026.

## Decisión

Todos los componentes del proyecto G3 (`G3.Core`, drivers, `G3.Gateway`, `G3.Simulator` y el futuro servicio `plant-data`) apuntan a **`.NET 10 LTS`** (`net10.0`), con soporte oficial hasta noviembre de 2028.

Además se habilitan globalmente vía `Directory.Build.props`:
- `<Nullable>enable</Nullable>`
- `<TreatWarningsAsErrors>true</TreatWarningsAsErrors>`
- `<AnalysisLevel>latest-recommended</AnalysisLevel>`

## Consecuencias

- **Positivas:** Soporte LTS vigente, rendimiento mejorado en `System.Threading.Channels` y GC para workloads de larga duración, despliegue multiplataforma (Linux systemd y Windows Service) y binarios *self-contained*.
- **Costos:** Los entornos de desarrollo y CI deben contar con el SDK de .NET 10.
