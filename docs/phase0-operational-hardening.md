# Fase 0 — controles operativos

## Flujo de actualización y análisis

1. `Update Binance Spot Market Data` se ejecuta cada hora UTC al minuto 17 y también permite ejecución manual.
2. El workflow valida los CSV, actualiza `data/manifest.json` y publica los datos exclusivamente en `market-data`.
3. Cuando la actualización termina correctamente, `Generate Quant Research Report` se inicia mediante `workflow_run`.
4. El análisis descarga el snapshot ya publicado, verifica sus hashes y calidad, aplica el control de frescura de runtime y publica `reports/quant_analysis.json` en `market-data`.
5. Ambos workflows comparten el grupo de concurrencia `market-data-update`, para serializar las publicaciones en la rama de datos.

La generación manual del informe sigue disponible mediante `workflow_dispatch`.

## Data gate de runtime

El motor de análisis y el backtester verifican el snapshot contra el reloj UTC al comenzar:

- `generated_at_utc` del manifiesto: máximo 75 minutos.
- Última vela 1H cerrada de BTCUSDT, ETHUSDT, SOLUSDT y XRPUSDT: máximo 75 minutos.
- Las cuatro últimas velas 1H deben compartir el mismo cierre.
- Los timestamps deben incluir zona horaria; timestamps futuros superiores a 120 segundos bloquean el proceso.
- Se mantienen las comprobaciones previas de hash SHA-256, filas, calidad y alineación.

El JSON del motor y del backtester usa schema v2 e incluye `data_freshness`, `checked_at_utc`, `manifest_age_minutes`, `data_age_minutes` y las edades por activo. El backtest histórico sigue utilizando sus ventanas temporales seleccionadas, pero no puede partir de un snapshot actual obsoleto.

## Alertas

`.github/workflows/phase0-data-health-alerts.yml`:

- Se ejecuta cada 15 minutos y al completarse los workflows de actualización o análisis.
- Comprueba la edad del manifiesto y de las últimas velas 1H (máximo 75 minutos).
- Comprueba que el informe exista, corresponda al `generated_at_utc` del manifiesto actual y no tenga más de 90 minutos cuando corresponde validar el informe.
- Reacciona ante fallos de los workflows.
- Abre o actualiza incidencias de GitHub para alertas activas y las cierra con un comentario cuando se recupera el servicio.

Las alertas se publican como Issues en este repositorio; los usuarios deben tener activadas las notificaciones de GitHub para recibir avisos. El monitor no envía mensajes a Binance ni ejecuta operaciones.

## Evento de interrupción del 24/03/2023

La clasificación Spot-wide se conserva porque Binance documentó la suspensión y la reanudación del mercado. Además, la revisión de los CSV de 1H de los cuatro símbolos encontró, para cada uno:

- Vela 12:00 UTC sin operaciones, con `close_time` abreviado aproximadamente a las 12:39 UTC.
- Ausencia de la vela 13:00 UTC.
- Reanudación de velas con operaciones a las 14:00 UTC.

Las observaciones específicas de ETHUSDT y XRPUSDT quedan registradas en `config/known_market_events.json` y se cubren con pruebas por símbolo. No se crean velas sintéticas ni se rellenan huecos.

## Criterio de aceptación pendiente

El cron no se considera aceptado definitivamente solo por existir en YAML o por unas pocas ejecuciones correctas. La salida de Fase 0 exige siete días consecutivos de ejecuciones `schedule` exitosas, sin fallos, y revisar que los informes publicados correspondan a cada snapshot. Este período debe observarse después de integrar los cambios en `main`; el PR por sí solo no lo satisface.
