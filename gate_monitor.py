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

GATE_WS_URL = "wss://api.gateio.ws/ws/v4/"


class GateWebSocketConnection(BaseWebSocketConnection):
    """WebSocket соединение для Gate.io"""
    def __init__(self, connection_id: int, rate_limiter: RateLimiter, monitor=None):
        super().__init__(connection_id, rate_limiter, "Gate.io", monitor)
        self.debug_mode = True  # Включаем подробное логирование для теста
    
    def format_symbol_for_ws(self, symbol: str) -> str:
        # Gate.io использует формат BTC_USDT (подчеркивание вместо слеша)
        return symbol.replace('/', '_')
    
    def format_symbol_for_display(self, symbol: str) -> str:
        return symbol.replace('/', '')
    
    async def connect(self) -> bool:
        """Подключение к WebSocket"""
        try:
            
            self.session = aiohttp.ClientSession()
            self.ws = await self.session.ws_connect(
                GATE_WS_URL,
                heartbeat=30,
                autoping=True
            )
            
            return True
            
        except Exception as e:
            logger.error(f"[Gate.io Conn {self.connection_id}] ❌ Ошибка: {e}")
            return False
    
    async def subscribe_batch(self, symbols_batch: List[str]) -> bool:
        """Подписка на батч пар для Gate.io"""
        if not symbols_batch:
            return False
        
        await self.rate_limiter.wait_if_needed()
        
        # Gate.io подписывается на каналы вида: spot.trades.BTC_USDT
        subscriptions = []
        for symbol in symbols_batch:
            ws_symbol = self.format_symbol_for_ws(symbol)
            subscriptions.append({
                "time": int(time.time()),
                "channel": "spot.trades",
                "event": "subscribe",
                "payload": [ws_symbol]
            })
        
        
        try:
            if not self.ws or self.ws.closed:
                logger.error(f"[Gate.io Conn {self.connection_id}] ❌ WebSocket закрыт")
                return False
            
            # Gate.io требует отправлять подписки по одной или батчем
            for i, sub_msg in enumerate(subscriptions):
                await self.ws.send_json(sub_msg)
                await asyncio.sleep(0.2)  # Небольшая задержка между подписками
            
            # Ждем подтверждения (может быть несколько ответов)
            confirmed = 0
            for _ in range(len(subscriptions)):
                try:
                    response = await asyncio.wait_for(self.ws.receive(), timeout=5.0)
                    
                    if response.type == aiohttp.WSMsgType.TEXT:
                        data = json.loads(response.data)
                        
                        # Gate.io возвращает {"event": "subscribe", "channel": "spot.trades", ...}
                        if data.get('event') == 'subscribe':
                            if data.get('result') is not None or 'error' not in data:
                                confirmed += 1
                            else:
                                error_msg = data.get('error', {}).get('message', 'Неизвестная ошибка')
                                logger.error(f"[Gate.io Conn {self.connection_id}] ❌ Ошибка подписки: {error_msg}")
                                logger.error(f"[Gate.io Conn {self.connection_id}] Полный ответ: {json.dumps(data, indent=2)}")
                                
                    elif response.type == aiohttp.WSMsgType.CLOSED:
                        logger.error(f"[Gate.io Conn {self.connection_id}] ❌ Соединение закрыто во время подписки")
                        return False
                        
                except asyncio.TimeoutError:
                    logger.warning(f"[Gate.io Conn {self.connection_id}] ⚠️ Таймаут ожидания подтверждения подписки")
                    break
            
            if confirmed > 0 or len(subscriptions) == 1:
                self.active_subscriptions.update(symbols_batch)
                return True
            else:
                logger.error(f"[Gate.io Conn {self.connection_id}] ❌ Не получено подтверждений подписки")
                return False
                
        except Exception as e:
            logger.error(f"[Gate.io Conn {self.connection_id}] ❌ Ошибка подписки: {e}")
            import traceback
            logger.error(traceback.format_exc())
            return False
    
    async def process_trade_message(self, msg_data: dict):
        """Обработка сообщения о сделке от Gate.io"""
        try:
            # Логируем все входящие сообщения для отладки
            event = msg_data.get('event')
            channel = msg_data.get('channel', '')
            
            # Gate.io формат может быть разным, проверяем несколько вариантов
            if event == 'update' and 'spot.trades' in channel:
                result = msg_data.get('result', {})
                if not result:
                    logger.debug(f"[Gate.io Conn {self.connection_id}] 📥 Сообщение без result: {json.dumps(msg_data)}")
                    return
                
                # Извлекаем символ из result.currency_pair (Gate.io формат)
                ws_symbol = result.get('currency_pair')
                
                # Если не нашли в currency_pair, пробуем другие варианты
                if not ws_symbol:
                    # Пробуем из канала (если формат spot.trades.BTC_USDT)
                    if '.' in channel:
                        parts = channel.split('.')
                        if len(parts) > 2:
                            ws_symbol = parts[-1]
                    
                    # Пробуем из payload
                    if not ws_symbol:
                        payload = msg_data.get('payload', [])
                        if payload and len(payload) > 0:
                            ws_symbol = payload[0]
                
                if not ws_symbol:
                    logger.debug(f"[Gate.io Conn {self.connection_id}] ⚠️ Не удалось извлечь символ")
                    return
                
                # Находим оригинальный символ
                symbol = None
                for rest_symbol, ws_sym in self.symbol_mapping.items():
                    if ws_sym == ws_symbol:
                        symbol = rest_symbol
                        break
                
                if not symbol:
                    logger.debug(f"[Gate.io Conn {self.connection_id}] ⚠️ Символ {ws_symbol} не найден в mapping")
                    return
                
                # Преобразуем формат Gate.io в общий формат
                # Gate.io использует create_time_ms в формате строки "1766256707999.152000"
                create_time_ms = result.get('create_time_ms')
                if create_time_ms:
                    # Если строка, берем целую часть
                    if isinstance(create_time_ms, str):
                        create_time = int(float(create_time_ms))
                    else:
                        create_time = int(create_time_ms)
                else:
                    # Fallback на create_time (в секундах)
                    create_time = result.get('create_time', msg_data.get('time', int(time.time())))
                    if create_time < 1e10:  # Если в секундах, а не миллисекундах
                        create_time = create_time * 1000
                
                trade = {
                    'timestamp': create_time,
                    'price': float(result.get('price', 0)),
                    'amount': float(result.get('amount', 0)),
                    'side': result.get('side', 'buy').lower(),
                }
                
                trade_value = trade['price'] * trade['amount']
                trade['usdt_value'] = trade_value
                
                await self.process_trade(symbol, trade)
            
            elif event == 'subscribe':
                logger.debug(f"[Gate.io Conn {self.connection_id}] ✅ Подписка подтверждена")
            
            else:
                # Логируем неизвестные сообщения только в debug
                logger.debug(f"[Gate.io Conn {self.connection_id}] 📥 Неизвестное сообщение: {event}")
            
        except Exception as e:
            logger.error(f"[Gate.io Conn {self.connection_id}] ❌ Ошибка обработки сообщения: {e}")
            logger.error(f"[Gate.io Conn {self.connection_id}] Данные: {json.dumps(msg_data)}")
            import traceback
            logger.error(traceback.format_exc())
    
    async def send_ping(self):
        """Отправка ping для Gate.io"""
        while self.is_running:
            try:
                if self.ws and not self.ws.closed:
                    # Gate.io использует ping в формате {"time": timestamp, "channel": "spot.ping"}
                    ping_msg = {
                        "time": int(time.time()),
                        "channel": "spot.ping"
                    }
                    await self.ws.send_json(ping_msg)
                    logger.debug(f"[Gate.io Conn {self.connection_id}] 📤 Ping отправлен")
                await asyncio.sleep(config.PING_INTERVAL)
            except Exception as e:
                logger.error(f"[Gate.io Conn {self.connection_id}] Ошибка ping: {e}")
                break
    
    async def listen(self):
        """Прослушивание сообщений с подробным логированием для отладки"""
        
        message_count = 0
        last_log_time = time.time()
        
        try:
            async for msg in self.ws:
                if not self.is_running:
                    break
                
                message_count += 1
                
                if msg.type == aiohttp.WSMsgType.TEXT:
                    try:
                        data = json.loads(msg.data)
                        await self.process_trade_message(data)
                    except json.JSONDecodeError as e:
                        logger.error(f"[Gate.io Conn {self.connection_id}] ❌ Ошибка парсинга JSON: {e}, данные: {msg.data}")
                    
                    # Логирование статистики каждую минуту
                    current_time = time.time()
                    if current_time - last_log_time > 60:
                        active_pairs = len(self.trade_history)
                        last_log_time = current_time
                
                elif msg.type == aiohttp.WSMsgType.CLOSED:
                    logger.warning(f"[Gate.io Conn {self.connection_id}] 🔌 Соединение закрыто")
                    break
                    
        except Exception as e:
            logger.error(f"[Gate.io Conn {self.connection_id}] Ошибка чтения: {e}")
            import traceback
            logger.error(traceback.format_exc())


class GateMultiConnectionMonitor(BaseMultiConnectionMonitor):
    """Менеджер нескольких соединений для Gate.io"""
    def __init__(self):
        super().__init__("Gate.io")
    
    async def get_all_low_volume_pairs(self) -> List[str]:
        """Получение ВСЕХ пар с объемом <10M USDT с фильтрацией Binance"""
        # Логируем черный список
        blacklist = getattr(config, 'BLACKLIST_GATE', [])
        if blacklist:
            logger.info(f"[Gate.io] 🚫 Черный список: {', '.join(blacklist)}")
        else:
            logger.info(f"[Gate.io] 🚫 Черный список: пуст")

        if config.TEST_MODE:
            # ТЕСТОВЫЙ РЕЖИМ: Расширенный список пар
            test_pairs = [
                "MILADYCULT/USDT",
                "OMI/USDT",
                "NODE/USDT",
                "ELIZAOS/USDT",
                "VGX/USDT"
            ]
            
            exchange = ccxt.gateio()
            try:
                markets = exchange.load_markets()
                valid_pairs = []
                
                for test_pair in test_pairs:
                    if test_pair not in markets:
                        logger.warning(f"[Gate.io] ⚠️ Пара {test_pair} не найдена на Gate.io")
                        continue
                    
                    market = markets[test_pair]
                    if not market.get('active', False):
                        logger.warning(f"[Gate.io] ⚠️ Пара {test_pair} неактивна")
                        continue
                    
                    # Получаем объем для информации
                    try:
                        ticker = exchange.fetch_ticker(test_pair)
                        volume_24h = ticker.get('quoteVolume', 0)
                        self.pair_volumes[test_pair] = volume_24h
                        valid_pairs.append(test_pair)
                    except Exception as e:
                        logger.warning(f"[Gate.io] ⚠️ Не удалось получить тикер для {test_pair}: {e}")
                        self.pair_volumes[test_pair] = 0
                        valid_pairs.append(test_pair)  # Добавляем даже без объема
                
                return valid_pairs
                
            except Exception as e:
                logger.error(f"[Gate.io] ❌ Ошибка получения тестовых пар: {e}")
                import traceback
                logger.error(traceback.format_exc())
                return []

        if config.FILTER_BINANCE_PAIRS:
            self.binance_pairs = await self.get_binance_spot_pairs()

        exchange = ccxt.gateio()

        try:
            markets = exchange.load_markets()
            logger.info(f"[Gate.io] Всего пар на Gate.io: {len(markets)}")

            low_volume_pairs = []
            filtered_by_binance = 0
            filtered_by_volume = 0
            total_checked = 0

            for symbol, market in markets.items():
                if not (market['spot'] and market['quote'] == 'USDT' and market['active']):
                    continue

                total_checked += 1

                if total_checked % 100 == 0:
                    logger.info(f"[Gate.io] Проверено {total_checked} пар...")

                if config.FILTER_BINANCE_PAIRS and symbol in self.binance_pairs:
                    filtered_by_binance += 1
                    continue

                # Исключаем пары из черного списка
                blacklist = getattr(config, 'BLACKLIST_GATE', [])
                if symbol in blacklist:
                    continue

                try:
                    ticker = exchange.fetch_ticker(symbol)
                    volume_24h = ticker.get('quoteVolume', 0)

                    # Проверяем диапазон объемов
                    volume_ok = volume_24h and volume_24h <= config.MAX_DAILY_VOLUME
                    if config.MIN_DAILY_VOLUME > 0:
                        volume_ok = volume_ok and volume_24h >= config.MIN_DAILY_VOLUME

                    if volume_ok:
                        low_volume_pairs.append(symbol)
                        self.pair_volumes[symbol] = volume_24h
                    else:
                        filtered_by_volume += 1

                except Exception:
                    continue

            low_volume_pairs.sort(key=lambda x: self.pair_volumes.get(x, float('inf')))

            if config.MAX_PAIRS_TO_MONITOR > 0 and len(low_volume_pairs) > config.MAX_PAIRS_TO_MONITOR:
                low_volume_pairs = low_volume_pairs[:config.MAX_PAIRS_TO_MONITOR]

            return low_volume_pairs

        except Exception as e:
            logger.error(f"[Gate.io] ❌ Ошибка получения пар: {e}")
            import traceback
            logger.error(traceback.format_exc())
            return []
    
    def get_max_connections(self, pairs_count: int = 0) -> int:
        """Получение максимального количества соединений для Gate.io"""
        # Если указано явное количество соединений в конфиге, используем его
        if config.MAX_CONNECTIONS_GATE > 0:
            return config.MAX_CONNECTIONS_GATE
        
        if config.AUTO_CALCULATE_CONNECTIONS and pairs_count > 0:
            # Gate.io: используем 80 подписок на соединение
            gate_pairs_per_conn = 80
            # Рассчитываем необходимое количество соединений (округление вверх)
            calculated = max(1, (pairs_count + gate_pairs_per_conn - 1) // gate_pairs_per_conn)
            logger.info(f"[Gate.io] 📊 Автоматический расчет: {pairs_count} пар / {gate_pairs_per_conn} пар на соединение = {calculated} соединений")
            return calculated
        
        return config.MAX_CONNECTIONS if config.MAX_CONNECTIONS > 0 else 1
    
    def create_connection(self, connection_id: int, rate_limiter: RateLimiter, monitor):
        """Создание соединения для Gate.io"""
        return GateWebSocketConnection(connection_id, rate_limiter, monitor)

