import asyncio
import aiohttp
import json
import logging
import time
from typing import List, Set
import ccxt

from base_exchange import BaseWebSocketConnection, BaseMultiConnectionMonitor, RateLimiter
import config

logger = logging.getLogger(__name__)

# Bitget WebSocket URL для публичных данных
BITGET_WS_URL = "wss://ws.bitget.com/v2/ws/public"


class BitgetWebSocketConnection(BaseWebSocketConnection):
    """WebSocket соединение для Bitget"""
    def __init__(self, connection_id: int, rate_limiter: RateLimiter, monitor=None):
        super().__init__(connection_id, rate_limiter, "Bitget", monitor)
    
    def format_symbol_for_ws(self, symbol: str) -> str:
        # Bitget использует формат BTCUSDT (без слеша)
        return symbol.replace('/', '')
    
    def format_symbol_for_display(self, symbol: str) -> str:
        return symbol.replace('/', '')
    
    async def connect(self) -> bool:
        """Подключение к WebSocket"""
        try:
            logger.info(f"[Bitget Conn {self.connection_id}] 🔗 Подключаюсь...")
            
            self.session = aiohttp.ClientSession()
            # Отключаем autoping, используем свой ping механизм через send_ping()
            self.ws = await self.session.ws_connect(
                BITGET_WS_URL,
                heartbeat=30,
                autoping=False
            )
            
            logger.info(f"[Bitget Conn {self.connection_id}] ✅ Подключено")
            return True
            
        except Exception as e:
            logger.error(f"[Bitget Conn {self.connection_id}] ❌ Ошибка: {e}")
            return False
    
    async def subscribe_batch(self, symbols_batch: List[str]) -> bool:
        """Подписка на батч пар для Bitget"""
        if not symbols_batch:
            return False
        
        await self.rate_limiter.wait_if_needed()
        
        # Bitget формат подписки:
        # {
        #   "op": "subscribe",
        #   "args": [
        #     {
        #       "instType": "SPOT",
        #       "channel": "trade",
        #       "instId": "BTCUSDT"
        #     }
        #   ]
        # }
        args = []
        for symbol in symbols_batch:
            ws_symbol = self.format_symbol_for_ws(symbol)
            args.append({
                "instType": "SPOT",
                "channel": "trade",
                "instId": ws_symbol
            })
            self.symbol_mapping[ws_symbol] = symbol
        
        subscription_msg = {
            "op": "subscribe",
            "args": args
        }
        
        try:
            if not self.ws or self.ws.closed:
                logger.error(f"[Bitget Conn {self.connection_id}] ❌ WebSocket закрыт")
                return False
            
            logger.info(f"[Bitget Conn {self.connection_id}] 📤 Отправка подписки на {len(symbols_batch)} пар")
            await self.ws.send_json(subscription_msg)
            
            # Ждем подтверждение подписки
            try:
                response = await asyncio.wait_for(self.ws.receive(), timeout=5.0)
                
                if response.type == aiohttp.WSMsgType.TEXT:
                    data = json.loads(response.data)
                    
                    # Извлекаем название монеты из ответа для логирования
                    inst_id = data.get('arg', {}).get('instId', 'N/A')
                    
                    # Bitget может вернуть:
                    # 1. {"event": "subscribe", "arg": {...}, "code": "0", "msg": "success"} - подтверждение подписки
                    # 2. {"action": "snapshot", "arg": {...}, "data": [...]} - данные о сделках (значит подписка успешна!)
                    # 3. {"event": "error", "code": "...", "msg": "..."} - ошибка
                    # Bitget возвращает {"event": "subscribe", "arg": {...}} без поля "code"
                    if data.get('event') == 'subscribe':
                        self.active_subscriptions.update(symbols_batch)
                        logger.info(f"[Bitget Conn {self.connection_id}] ✅ {inst_id} - подписка успешна")
                        return True
                    elif data.get('event') == 'error':
                        error_msg = data.get('msg', 'Неизвестная ошибка')
                        error_code = data.get('code', 'N/A')
                        logger.error(f"[Bitget Conn {self.connection_id}] ❌ {inst_id} - ошибка подписки: {error_msg} (код: {error_code})")
                        return False
                    elif data.get('action') in ['snapshot', 'update'] and data.get('arg', {}).get('channel') == 'trade':
                        # Это данные о сделках - подписка успешна!
                        self.active_subscriptions.update(symbols_batch)
                        logger.info(f"[Bitget Conn {self.connection_id}] ✅ {inst_id} - подписка успешна (получены данные)")
                        # Обрабатываем полученные данные
                        await self.process_trade_message(data)
                        return True
                    else:
                        # Пробуем считать успешным, если нет явной ошибки
                        if 'error' not in str(data).lower() and 'fail' not in str(data).lower():
                            self.active_subscriptions.update(symbols_batch)
                            logger.info(f"[Bitget Conn {self.connection_id}] ✅ {inst_id} - подписка успешна")
                            return True
                        else:
                            error_msg = data.get('msg', 'Неизвестная ошибка')
                            logger.error(f"[Bitget Conn {self.connection_id}] ❌ {inst_id} - ошибка подписки: {error_msg}")
                            return False
                        
            except asyncio.TimeoutError:
                logger.warning(f"[Bitget Conn {self.connection_id}] ⚠️ Таймаут ожидания подтверждения подписки")
                # Считаем успешным, если нет ошибки
                self.active_subscriptions.update(symbols_batch)
                return True
                
        except Exception as e:
            logger.error(f"[Bitget Conn {self.connection_id}] ❌ Ошибка подписки: {e}")
            import traceback
            logger.error(traceback.format_exc())
            return False
    
    async def process_trade_message(self, msg_data: dict):
        """Обработка сообщения о сделке от Bitget"""
        try:
            # Bitget отправляет данные в формате:
            # {
            #   "action": "snapshot" или "update",
            #   "arg": {
            #     "instType": "SPOT",
            #     "channel": "trade",
            #     "instId": "BTCUSDT"
            #   },
            #   "data": [
            #     {
            #       "ts": "1234567890123",
            #       "price": "50000.0",
            #       "size": "0.001",
            #       "side": "buy" или "sell",
            #       "tradeId": "123456"
            #     }
            #   ]
            # }
            
            if msg_data.get('action') not in ['snapshot', 'update']:
                return
            
            arg = msg_data.get('arg', {})
            if arg.get('channel') != 'trade' or arg.get('instType') != 'SPOT':
                return
            
            inst_id = arg.get('instId')
            if not inst_id:
                return
            
            # Находим оригинальный символ
            symbol = self.symbol_mapping.get(inst_id)
            if not symbol:
                # Пробуем найти по формату без слеша
                symbol = inst_id
                for rest_symbol, ws_sym in self.symbol_mapping.items():
                    if ws_sym == inst_id:
                        symbol = rest_symbol
                        break
            
            data = msg_data.get('data', [])
            if not data:
                return
            
            for trade_data in data:
                try:
                    price = float(trade_data.get('price', 0))
                    size = float(trade_data.get('size', 0))
                    side = trade_data.get('side', 'buy')
                    ts = trade_data.get('ts')
                    
                    if price <= 0 or size <= 0:
                        continue
                    
                    # Конвертируем timestamp (может быть строкой или числом)
                    if isinstance(ts, str):
                        timestamp = int(ts)
                    else:
                        timestamp = int(ts) if ts else int(time.time() * 1000)
                    
                    trade = {
                        'timestamp': timestamp,
                        'price': price,
                        'amount': size,
                        'side': side,
                    }
                    
                    trade_value = trade['price'] * trade['amount']
                    trade['usdt_value'] = trade_value
                    
                    await self.process_trade(symbol, trade)
                    
                except (ValueError, KeyError) as e:
                    logger.debug(f"[Bitget Conn {self.connection_id}] ⚠️ Ошибка обработки сделки: {e}, данные: {trade_data}")
                    continue
                    
        except Exception as e:
            logger.error(f"[Bitget Conn {self.connection_id}] ❌ Ошибка обработки сообщения: {e}")
            logger.error(f"[Bitget Conn {self.connection_id}] Данные: {json.dumps(msg_data, indent=2)}")
            import traceback
            logger.error(traceback.format_exc())
    
    async def send_ping(self):
        """Отправка ping для Bitget"""
        while self.is_running:
            try:
                await asyncio.sleep(config.PING_INTERVAL)
                if self.ws and not self.ws.closed:
                    # Bitget использует ping в формате {"op": "ping"}
                    ping_msg = {"op": "ping"}
                    await self.ws.send_json(ping_msg)
                    logger.debug(f"[Bitget Conn {self.connection_id}] 📤 Ping отправлен")
                else:
                    logger.warning(f"[Bitget Conn {self.connection_id}] ⚠️ WebSocket закрыт, ping не отправлен")
                    break
            except Exception as e:
                logger.error(f"[Bitget Conn {self.connection_id}] ❌ Ошибка ping: {e}")
                break
    
    async def listen(self):
        """Прослушивание сообщений"""
        message_count = 0
        last_log_time = time.time()
        last_pong_time = time.time()
        
        try:
            async for msg in self.ws:
                if not self.is_running:
                    logger.info(f"[Bitget Conn {self.connection_id}] Остановка по запросу")
                    break
                
                message_count += 1
                
                if msg.type == aiohttp.WSMsgType.TEXT:
                    try:
                        data = json.loads(msg.data)
                        
                        # Обрабатываем ping/pong
                        if data.get('op') == 'pong':
                            last_pong_time = time.time()
                            logger.debug(f"[Bitget Conn {self.connection_id}] 📥 Pong получен")
                            continue
                        
                        # Обрабатываем события подписки (пропускаем, они уже обработаны в subscribe_batch)
                        if data.get('event') in ['subscribe', 'unsubscribe']:
                            continue
                        
                        # Обрабатываем данные о сделках (не логируем каждое сообщение)
                        try:
                            await self.process_trade_message(data)
                        except Exception as e:
                            # Логируем ошибку, но не прерываем соединение
                            logger.debug(f"[Bitget Conn {self.connection_id}] ⚠️ Ошибка обработки сообщения: {e}")
                            continue
                        
                    except json.JSONDecodeError as e:
                        logger.error(f"[Bitget Conn {self.connection_id}] ❌ Ошибка парсинга JSON: {e}, данные: {msg.data}")
                
                elif msg.type == aiohttp.WSMsgType.CLOSED:
                    # Проверяем, когда был последний pong
                    time_since_pong = time.time() - last_pong_time
                    logger.warning(f"[Bitget Conn {self.connection_id}] 🔌 Соединение закрыто сервером (последний pong: {time_since_pong:.1f}с назад, сообщений получено: {message_count})")
                    break
                
                elif msg.type == aiohttp.WSMsgType.ERROR:
                    logger.error(f"[Bitget Conn {self.connection_id}] ❌ Ошибка WebSocket: {msg.data}")
                    break
                
                # Логирование статистики каждую минуту
                current_time = time.time()
                if current_time - last_log_time > 60:
                    active_pairs = len(self.trade_history)
                    time_since_pong = current_time - last_pong_time
                    logger.info(f"[Bitget Conn {self.connection_id}] 📊 Статистика: {message_count} сообщений, {active_pairs} активных пар, последний pong: {time_since_pong:.1f}с назад")
                    last_log_time = current_time
                    
        except asyncio.CancelledError:
            logger.debug(f"[Bitget Conn {self.connection_id}] Задача отменена")
            raise
        except Exception as e:
            logger.error(f"[Bitget Conn {self.connection_id}] ❌ Ошибка чтения WebSocket: {e}")
            import traceback
            logger.error(traceback.format_exc())
    
    async def cleanup(self):
        """Очистка ресурсов"""
        await super().cleanup()


class BitgetMultiConnectionMonitor(BaseMultiConnectionMonitor):
    """Менеджер нескольких соединений для Bitget"""
    def __init__(self):
        super().__init__("Bitget")
    
    async def get_all_low_volume_pairs(self) -> List[str]:
        """Получение ВСЕХ пар с объемом <10M USDT с фильтрацией Binance"""
        # Логируем черный список
        blacklist = getattr(config, 'BLACKLIST_BITGET', [])
        if blacklist:
            logger.info(f"[Bitget] 🚫 Черный список: {', '.join(blacklist)}")
        else:
            logger.info(f"[Bitget] 🚫 Черный список: пуст")
        
        logger.info("[Bitget] 🔍 Получаем пары с объемом <10M USDT...")
        
        binance_pairs = set()
        if config.FILTER_BINANCE_PAIRS:
            logger.info(f"🔍 Получаем пары с Binance Spot...")
            try:
                binance = ccxt.binance({
                    'enableRateLimit': True,
                    'options': {
                        'defaultType': 'spot',
                    }
                })
                binance_markets = await asyncio.to_thread(binance.load_markets)
                binance_pairs = {s for s in binance_markets.keys() if s.endswith('/USDT')}
                logger.info(f"✅ Найдено {len(binance_pairs)} пар на Binance Spot")
            except Exception as e:
                logger.error(f"❌ Ошибка получения пар Binance: {e}")
        
        exchange = ccxt.bitget()
        
        try:
            # Получаем все спотовые пары
            markets = await asyncio.to_thread(exchange.load_markets)
            
            # Фильтруем только USDT пары
            usdt_pairs = [symbol for symbol in markets.keys() if symbol.endswith('/USDT')]
            logger.info(f"[Bitget] Всего USDT пар: {len(usdt_pairs)}")
            
            # Фильтруем пары по объему и исключаем Binance
            filtered_pairs = []
            checked = 0
            
            for symbol in usdt_pairs:
                checked += 1
                if checked % 100 == 0:
                    logger.info(f"[Bitget] Проверено {checked} пар...")
                
                market = markets[symbol]
                
                # Проверяем, что пара активна
                if not market.get('active', True):
                    continue
                
                # Исключаем пары с Binance Spot
                if config.FILTER_BINANCE_PAIRS and symbol in binance_pairs:
                    continue
                
                # Исключаем пары из черного списка
                blacklist = getattr(config, 'BLACKLIST_BITGET', [])
                if symbol in blacklist:
                    continue
                
                # Получаем объем за 24 часа
                try:
                    ticker = await asyncio.to_thread(exchange.fetch_ticker, symbol)
                    volume_24h = ticker.get('quoteVolume', 0)  # Объем в USDT
                    
                    if volume_24h >= config.MIN_DAILY_VOLUME and volume_24h <= config.MAX_DAILY_VOLUME:
                        filtered_pairs.append(symbol)
                        self.pair_volumes[symbol] = volume_24h
                        
                except Exception as e:
                    logger.debug(f"[Bitget] Ошибка получения тикера для {symbol}: {e}")
                    continue
            
            logger.info(f"[Bitget] Количество найденных монет: {len(filtered_pairs)}")
            
            if config.FILTER_BINANCE_PAIRS:
                logger.info(f"[Bitget] Binance Spot: исключен")
            
            return filtered_pairs
            
        except Exception as e:
            logger.error(f"[Bitget] ❌ Ошибка получения пар: {e}")
            import traceback
            logger.error(traceback.format_exc())
            return []
    
    def create_connection(self, connection_id: int, rate_limiter: RateLimiter, monitor):
        """Создание соединения для Bitget"""
        return BitgetWebSocketConnection(connection_id, rate_limiter, monitor)
    
    def get_max_connections(self, pairs_count: int = 0) -> int:
        """Получение максимального количества соединений для Bitget"""
        # Если указано явное количество соединений в конфиге, используем его
        if config.MAX_CONNECTIONS_BITGET > 0:
            return config.MAX_CONNECTIONS_BITGET
        
        if config.AUTO_CALCULATE_CONNECTIONS and pairs_count > 0:
            # Bitget: используем 50 подписок на соединение для стабильности
            bitget_pairs_per_conn = 50
            # Рассчитываем необходимое количество соединений (округление вверх)
            calculated = max(1, (pairs_count + bitget_pairs_per_conn - 1) // bitget_pairs_per_conn)
            logger.info(f"[Bitget] 📊 Автоматический расчет: {pairs_count} пар / {bitget_pairs_per_conn} пар на соединение = {calculated} соединений")
            return calculated
        
        return config.MAX_CONNECTIONS if config.MAX_CONNECTIONS > 0 else 1

