# ADR-307: Selección de broker MQTT (borde y nube) y licencias

- **Estado:** Aceptado
- **Fecha:** 2026-12-21
- **Fase:** F2

## Contexto

El broker MQTT es el eje del Unified Namespace. Además del rendimiento y soporte de QoS 1 / Last Will, en 2025–2026 varios brokers comerciales cambiaron sus licencias de código abierto (por ejemplo hacia BSL/SSPL o ediciones restringidas), por lo que la elección debe contemplar tanto operación como licenciamiento.

## Decisión

1. **Desarrollo y borde local:** **Eclipse Mosquitto** (licencia EPL-2.0 / EDL-1.0, verdaderamente open source y sin restricciones comerciales) en `infra/docker-compose.yml` junto con **Toxiproxy** para inyección de cortes de red; además de `MQTTnet.Server` embebido para pruebas automatizadas en CI sin dependencias externas.
2. **Nube (producción multi-sitio):**
   - **Opción preferida:** **AWS IoT Core** (autenticación mutua X.509 por dispositivo, sin servidores que operar; compatible con Sparkplug B sobre MQTT 3.1.1/5.0 usando tópicos `spBv1.0/...` y QoS 1).
   - **Alternativa autoadministrada:** clúster Mosquitto / NanoMQ / EMQX (revisando la licencia vigente de la edición desplegada antes de pasar a producción) en ECS.
3. **QoS:** **QoS 1 (`AtLeastOnce`)** para telemetría y *birth/death* certificates (evita la sobrecarga de 4 pasos de QoS 2, que además AWS IoT Core no soporta). Los duplicados posibles bajo QoS 1 se resuelven de forma determinista mediante la clave `(tagPath, sourceTimestamp, seq)`.

## Consecuencias

- **Positivas:** Licencia permisiva limpia en desarrollo/borde, compatibilidad directa con AWS IoT Core y deduplicación determinista aguas abajo.
- **Costos:** Los consumidores (historian `plant-data` en F3) deben implementar idempotencia por `(tagPath, sourceTimestamp, seq)`.
