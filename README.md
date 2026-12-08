# PRE-PUMP ENGINE V3 — Railway + GitHub

Scanner de contratos perpetuos lineales USDT de Binance USD-M Futures, Bybit Linear y OKX USDT SWAP. Envía alertas a Telegram y ofrece un panel web.

**Solo consume datos públicos. No envía órdenes ni necesita API keys privadas de los exchanges.**

## Despliegue rápido en Railway

1. Descomprime este ZIP.
2. Crea un repositorio nuevo en GitHub.
3. Sube el CONTENIDO de esta carpeta a la raíz del repositorio. `app.py`, `requirements.txt`, `Procfile` y `railway.json` deben quedar en la raíz, no dentro de otra subcarpeta.
4. En Railway, crea un proyecto: **New Project → Deploy from GitHub Repo** y selecciona el repositorio.
5. En el servicio, abre **Variables** y añade las variables de Telegram indicadas abajo.
6. Espera al despliegue. Railway detecta `railway.json` y ejecuta Uvicorn.
7. En **Settings → Networking**, genera un dominio público.
8. Abre `https://TU-DOMINIO/health` y comprueba que devuelve `{"status":"ok",...}`. Después abre la raíz del dominio para ver el panel.

## Variables obligatorias de Railway para Telegram

Añade en **Service → Variables**:

- `TELEGRAM_TOKEN` = token entregado por BotFather.
- `TELEGRAM_CHAT_ID` = ID del chat, grupo o canal al que el bot puede enviar mensajes.

No escribas estos valores en GitHub, README, `railway.json` ni en `.env.example`. No compartas el token en conversaciones o capturas. Si se expone, revócalo con BotFather y genera otro.

### Preparar Telegram

1. En Telegram, abre `@BotFather`, crea un bot con `/newbot` y copia el token.
2. Abre el nuevo bot y pulsa **Start** (o envía `/start`).
3. Obtén el `chat_id` con un método fiable, por ejemplo consultando `getUpdates` después de enviar un mensaje al bot. Para grupos, añade el bot al grupo y usa el ID del grupo.
4. Pega token e ID en las variables de Railway y vuelve a desplegar.

El bot no puede iniciar una conversación privada con un usuario que nunca haya iniciado el bot. Para canales, añade el bot como administrador con permiso para publicar.

## Variables opcionales

Los valores predeterminados están en `.env.example`. Se pueden copiar a Railway si quieres modificarlos:

- `EXCHANGES=binance,bybit,okx`
- `MAX_SYMBOLS_PER_EXCHANGE=120`
- `UNIVERSE_REFRESH_SECONDS=900`
- `MIN_24H_TURNOVER_USDT=1000000`
- `PREPUMP_SCORE=62`
- `BREAKOUT_SCORE=78`
- `ALERT_COOLDOWN_SECONDS=150`
- `OKX_REST_BASE=https://eea.okx.com`
- `OKX_WS_URL=wss://wseea.okx.com/ws/v5/public`

Railway proporciona `PORT` automáticamente. No es necesario definirlo manualmente. El proceso escucha en `0.0.0.0`.

## Qué verás

- `/` — panel web con las últimas señales.
- `/health` — comprobación de salud para Railway.
- `/api/status` — estado resumido de universos y Telegram.
- `/api/signals` — señales recientes en memoria.

## Qué hace la detección

- Analiza trades recientes, presión compradora/agresora, aceleración de volumen y operaciones, variación de precio, spread y confirmación de presión compradora en otros exchanges.
- Clasifica señales como `PRE-PUMP` o `BREAKOUT` mediante umbrales heurísticos configurables.
- Envía las alertas a Telegram mediante una cola y respeta pausas ante límites de envío.

## Limitaciones importantes

- El score es una clasificación heurística, no una probabilidad ni una garantía de pump.
- Esta versión utiliza operaciones y mejor bid/ask; **no reconstruye el libro L2 completo**, no detecta absorción L2 real y no incluye Open Interest, funding ni liquidaciones.
- Los mercados de cada exchange tienen distinta liquidez, agregación y especificación de contrato. La confirmación cruzada es orientativa.
- Los símbolos se seleccionan por volumen de 24 horas y se actualizan periódicamente; no es un detector instantáneo de nuevos listados.
- El historial del panel se mantiene en memoria y se pierde al reiniciar el servicio.
- Railway puede reiniciar el proceso o limitar recursos según el plan. Revisa logs y uso del servicio.
- No se ha validado la latencia extremo a extremo en tu cuenta Railway ni la entrega real a tu chat de Telegram. Haz una prueba controlada tras desplegar.

## Prueba local opcional

```bash
python -m venv .venv
# Windows: .venv\\Scripts\\activate
# Linux/macOS: source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
# Edita .env con las variables de Telegram
python app.py
```

Abre `http://localhost:8080`.

## Seguridad

Este proyecto no requiere claves privadas de Binance, Bybit ni OKX. No añadas claves de trading. Mantén el token de Telegram como secreto de Railway.


## Ajuste anti-exceso de señales (perfil estricto)

El paquete usa ahora valores iniciales más selectivos: score PRE-PUMP 75, BREAKOUT 88, al menos 12 operaciones en 10 segundos, 15.000 USDT de volumen en 10 segundos, compras agresoras >=58%, confirmación de al menos otro exchange y enfriamiento global de 10 minutos por activo (evita alertas duplicadas de Binance/Bybit/OKX). También limita el universo a 60 contratos por exchange con volumen diario mínimo de 5 millones USDT.

Puedes ajustar estos valores en Railway → tu servicio → Variables. Si aún hay demasiadas alertas, sube `PREPUMP_SCORE` a 80 y `MIN_VOLUME_10S_USDT` a 25000. Si deja de detectar oportunidades, baja `MIN_CROSS_EXCHANGE_CONFIRMATIONS` a 0 o `PREPUMP_SCORE` a 70.

## Abrir el panel web

Tras desplegar el servicio en Railway: abre el proyecto → servicio del bot → Settings → Networking → Generate Domain. Copia el dominio HTTPS generado y ábrelo en el navegador. La ruta raíz `/` muestra el panel; `/health` comprueba que la aplicación responde. El panel se actualiza automáticamente y muestra exchanges conectados, contratos vigilados, alertas en memoria y últimas señales.


## Actualización BPLC para BingX

Esta versión añade BingX USDT-M Perpetual como fuente de datos pública y como filtro local de calidad. No necesita API Key de BingX porque solo consume el WebSocket público de mercado.

### Qué hace el filtro BPLC

1. Detecta aceleración y compras agresivas en Binance, Bybit, OKX y BingX.
2. Antes de alertar, exige datos recientes del libro de BingX.
3. Calcula el desequilibrio comprador en los 10 primeros niveles de profundidad.
4. Exige persistencia del desequilibrio en varias actualizaciones, flujo comprador, volumen mínimo y spread máximo.
5. Descarta señales si el libro está desactualizado o la liquidez compradora desaparece rápidamente.

El filtro es experimental. Las órdenes visibles pueden cancelarse y el desequilibrio no garantiza ejecución ni dirección futura. Los umbrales son iniciales y deben calibrarse con datos registrados.

### Variables nuevas

- `BINGX_GATE_ENABLED=true`
- `BINGX_MIN_BOOK_IMBALANCE=0.56`
- `BINGX_MIN_BUY_AGGRESSOR_PCT=54`
- `BINGX_MAX_SPREAD_PCT=0.20`
- `BINGX_MIN_VOLUME_10S_USDT=5000`
- `BINGX_MAX_BOOK_AGE_SECONDS=3`
- `BINGX_MIN_BOOK_PERSISTENCE=0.70`

### Velocidad y ejecución

El programa solo genera alertas; no coloca órdenes. Para ejecutar manualmente más rápido, deja BingX abierto en la pantalla de futuros del contrato que operas y configura de antemano el modo de posición, margen, apalancamiento y tamaño. No compartas API Secret ni habilites permisos de retirada. Una futura ejecución automática debe empezar en VST/demo, con límites de riesgo, validación de cantidad/precio, protección de duplicados y confirmación explícita antes de pasar a real.

### Verificación

`/api/status` debe mostrar `bingx` en exchanges y `bingx_gate_enabled: true`. Si no hay señales al principio, puede ser porque el filtro necesita acumular snapshots del libro; no reduzcas los filtros sin revisar primero logs y datos.
