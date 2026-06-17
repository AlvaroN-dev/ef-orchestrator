# ef-orchestrator

Servicio nuevo (Fase 6). Junta los dos resultados de cierre de sesión y publica
el job para **Maverick (servicio EXTERNO)** una sola vez.

- Consume `recording.ready`, `voice.transcription.ready` y `session.started`
  (para el `language`) vía `ef-shared-kafka`.
- **Barrera `claim-once`** sobre `live.post_session_barrier`: registra cada
  señal y, con un `UPDATE ... WHERE NOT dispatched RETURNING` atómico, exactamente
  un consumidor "gana" el disparo → el job se publica una vez aunque haya
  entregas duplicadas (resuelve la carrera lost-update).
- Arma el **contrato de Maverick** (video + transcripción por URL, sin
  keyframes; `participants` leídos de `operational`) y lo **publica al topic
  `MAVERICK_JOB_TOPIC`** con `SafeProducer` (fail-open).

> **Maverick es externo y no es nuestro:** nosotros solo le mandamos el job por
> Kafka. No corremos su análisis ni persistimos sus observaciones; eso lo hace
> Maverick en su propio almacenamiento. El nombre del topic y el esquema exacto
> del mensaje son un **punto de acuerdo con el equipo de Maverick**.

Con `ORCHESTRATOR_ENABLED=false` no arranca.

## Ejecutar
```bash
pip install -e . -e ../ef-shared-kafka
python -m ef_orchestrator
```

## Tests
```bash
pip install -e ".[dev]"
pytest   # prueba el claim-once de la barrera + el contrato (sin DB ni Kafka real)
```
