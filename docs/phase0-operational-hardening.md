# Fase 0 — controles operativos

## Flujo de actualización y análisis

1. `Update Binance Spot Market Data` se ejecuta cada hora UTC al minuto 17 y también permite ejecución manual.
2. El workflow valida los CSV, actualiza `data/manifest.json` y publica los datos exclusivamente en `market-data`.
3. Cuando la actualización termina correctamente, `Generate Quant Research Report` se inicia mediante `workflow_run`.
4. El análisis descarga el snapshot ya publicado, verifica sus hashes y calidad, aplica el control de frescura de runtime y publica `reports/quant_analysis.json` en `market-data`.
5. Ambos workflows comparten el grupo de concurrencia `market-data-update`, para serializar las publicaciones en la rama de datos.

La generación manual del informe sigue disponible mediante `workflow_dispatch`. El monitor de salud también permite `workflow_dispatch` para una comprobación manual.

## Data gate de runtime

El motor de análisis y el backtester, por defecto, verifican el snapshot contra el reloj UTC al comenzar:

- `generated_at_utc` del manifiesto: máximo 75 minutos.
- Última vela 1H cerrada de BTCUSDT, ETHUSDT, SOLUSDT y XRPUSDT: máximo 75 minutos.
- Las cuatro últimas velas 1H deben compartir el mismo cierre.
- Los timestamps deben incluir zona horaria; timestamps futuros superiores a 120 segundos bloquean el proceso.
- Se mantienen las comprobaciones previas de hash SHA-256, filas, calidad y alineación.

El JSON del motor y del backtester usa schema v2 e incluye `data_freshness`, `checked_at_utc`, `manifest_age_minutes`, `data_age_minutes` y las edades por activo.

### Backtest histórico con snapshot antiguo

Por defecto, el backtester también bloquea snapshots con más de 75 minutos. Para repetir un backtest histórico con un snapshot archivado, la excepción debe solicitarse explícitamente:

```bash
python scripts/quant_backtest.py \
  --history-dir /ruta/al/snapshot/data/history \
  --manifest /ruta/al/snapshot/data/manifest.json \
  --allow-stale-snapshot
```

El JSON registra `configuration.allow_stale_snapshot`, `data_freshness.status=STALE_ALLOWED`, `stale_snapshot_override_requested`, `stale_snapshot_override_used` y las razones de antigüedad. El override solo relaja la antigüedad del manifiesto y de las últimas velas; no desactiva hashes, calidad, esquema, alineación, timestamps con zona horaria ni el rechazo de velas/timestamps futuros. No está disponible en el motor de señales ni como opción predeterminada.

## Alertas operativas

`.github/workflows/phase0-data-health-alerts.yml`:

- Se ejecuta cada 15 minutos, al completarse los workflows de actualización o análisis y manualmente.
- Usa un umbral operativo de 120 minutos para la antigüedad del manifiesto y las últimas velas 1H. Este umbral es deliberadamente más amplio que el data gate de 75 minutos: el recolector horario se programa al minuto :17 y el monitor puede ejecutarse al :15, antes de la siguiente actualización prevista.
- El informe debe tener como máximo 90 minutos y corresponder al manifiesto actual. En chequeos por schedule/manual se da una ventana de gracia de 30 minutos tras la actualización del manifiesto para permitir que termine el workflow de análisis; el evento de finalización del propio workflow de análisis se valida de inmediato.
- Reacciona ante fallos de los workflows.
- Consulta el historial de GitHub Actions y abre una alerta si no detecta una ejecución `schedule` reciente del recolector en 120 minutos, incluso cuando no llegó un evento `workflow_run`.
- Abre o actualiza incidencias de GitHub para alertas activas y las cierra con un comentario cuando se recupera el servicio.
- Si ya existe una incidencia abierta por fallo del workflow de actualización, suprime la incidencia separada de datos obsoletos para evitar dos alertas por la misma causa. Aplica el mismo criterio al fallo del workflow de análisis y la alerta de informe obsoleto.

Las alertas se publican como Issues en este repositorio; los usuarios deben tener activadas las notificaciones de GitHub para recibir avisos. El monitor no envía mensajes a Binance ni ejecuta operaciones.

### Límite de independencia del monitor

El evento `workflow_run` permite detectar que un workflow de actualización o análisis terminó con error, incluso cuando se inició por `schedule`. El chequeo programado puede detectar manifiestos que envejecen si se ejecuta. Sin embargo, el monitor sigue dependiendo de GitHub Actions: si GitHub deja de iniciar silenciosamente tanto el recolector como el propio monitor, no existe una señal interna capaz de detectarlo. Para garantizar detección de ausencia de ejecuciones del monitor se necesita un servicio externo de uptime que consulte GitHub Actions y notifique fuera de GitHub; ese servicio no está configurado por este PR y no se debe afirmar que existe.

## Evento de interrupción del 24/03/2023

La clasificación Spot-wide se conserva porque Binance documentó la suspensión y la reanudación del mercado. Además, la revisión de los CSV de 1H de los cuatro símbolos encontró, para cada uno:

- Vela 12:00 UTC sin operaciones, con `close_time` abreviado aproximadamente a las 12:39 UTC.
- Ausencia de la vela 13:00 UTC.
- Reanudación de velas con operaciones a las 14:00 UTC.

Las observaciones específicas de ETHUSDT y XRPUSDT quedan registradas en `config/known_market_events.json` y se cubren con pruebas por símbolo. No se crean velas sintéticas ni se rellenan huecos.

## Criterio de aceptación pendiente

El cron no se considera aceptado definitivamente solo por existir en YAML o por unas pocas ejecuciones correctas. La salida de Fase 0 exige siete días consecutivos de ejecuciones `schedule` exitosas, sin fallos, y revisar que los informes publicados correspondan a cada snapshot. Este período debe observarse después de integrar los cambios en `main`; el PR por sí solo no lo satisface.
