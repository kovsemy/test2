# WebSocket API подключение для Bybit и MEXC

## Bybit

**URL:** `wss://stream.bybit.com/v5/public/spot`

**Формат подписки:**
```json
{
  "op": "subscribe",
  "req_id": "unique_request_id",
  "args": ["publicTrade.BTCUSDT"]
}
```

**Пример подключения (Python):**
```python
import asyncio
import aiohttp
import json

async def connect_bybit():
    async with aiohttp.ClientSession() as session:
        async with session.ws_connect("wss://stream.bybit.com/v5/public/spot") as ws:
            # Подписка на сделки BTC/USDT
            subscribe_msg = {
                "op": "subscribe",
                "req_id": "test_1",
                "args": ["publicTrade.BTCUSDT"]
            }
            await ws.send_json(subscribe_msg)
            
            # Читаем сообщения
            async for msg in ws:
                if msg.type == aiohttp.WSMsgType.TEXT:
                    data = json.loads(msg.data)
                    print(data)

asyncio.run(connect_bybit())
```

**Формат данных о сделках:**
```json
{
  "topic": "publicTrade.BTCUSDT",
  "type": "snapshot",
  "ts": 1234567890000,
  "data": [
    {
      "T": 1234567890000,
      "s": "BTCUSDT",
      "S": "Buy",
      "v": "0.001",
      "p": "50000.00"
    }
  ]
}
```

---

## MEXC

**URL:** `wss://wbs-api.mexc.com/ws`

**Формат подписки:**
```json
{
  "method": "SUBSCRIPTION",
  "params": ["spot@public.aggre.deals.v3.api.pb@100ms@BTCUSDT"]
}
```

**Пример подключения (Python):**
```python
import asyncio
import aiohttp
import json

async def connect_mexc():
    async with aiohttp.ClientSession() as session:
        async with session.ws_connect("wss://wbs-api.mexc.com/ws") as ws:
            # Подписка на сделки BTC/USDT (агрегированные сделки, обновление каждые 100ms)
            subscribe_msg = {
                "method": "SUBSCRIPTION",
                "params": ["spot@public.aggre.deals.v3.api.pb@100ms@BTCUSDT"]
            }
            await ws.send_json(subscribe_msg)
            
            # Читаем сообщения
            async for msg in ws:
                if msg.type == aiohttp.WSMsgType.TEXT:
                    data = json.loads(msg.data)
                    print(data)
                elif msg.type == aiohttp.WSMsgType.BINARY:
                    # MEXC отправляет данные в Protobuf формате (бинарные)
                    print(f"Binary data: {len(msg.data)} bytes")

asyncio.run(connect_mexc())
```

**Формат ответа на подписку:**
```json
{
  "id": 0,
  "code": 0,
  "msg": "spot@public.aggre.deals.v3.api.pb@100ms@BTCUSDT"
}
```

**Важно:** MEXC отправляет данные о сделках в **Protobuf (бинарном) формате**, требуется парсинг Protobuf.

---

## Примечания

- **Bybit:** Символы в формате `BTCUSDT` (без слеша)
- **MEXC:** Символы в формате `BTCUSDT` (без слеша), данные в Protobuf
- Обе биржи требуют периодический ping для поддержания соединения
- Bybit: `{"op": "ping"}`
- MEXC: `{"method": "ping"}`

