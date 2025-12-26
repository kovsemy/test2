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

BYBIT_WS_URL = "wss://stream.bybit.com/v5/public/spot"


class BybitWebSocketConnection(BaseWebSocketConnection):
    """WebSocket соединение для Bybit"""
    def __init__(self, connection_id: int, rate_limiter: RateLimiter, monitor=None):
        super().__init__(connection_id, rate_limiter, "Bybit", monitor)
    
    def format_symbol_for_ws(self, symbol: str) -> str:
        return symbol.replace('/', '')
    
    def format_symbol_for_display(self, symbol: str) -> str:
        return symbol.replace('/', '')
    
    async def connect(self) -> bool:
        """Подключение к WebSocket"""
        try:
            logger.info(f"[Bybit Conn {self.connection_id}] 🔗 Подключаюсь...")
            
            self.session = aiohttp.ClientSession()
            self.ws = await self.session.ws_connect(
                BYBIT_WS_URL,
                heartbeat=30,
                autoping=True
            )
            
            logger.info(f"[Bybit Conn {self.connection_id}] ✅ Подключено")
            return True
            
        except Exception as e:
            logger.error(f"[Bybit Conn {self.connection_id}] ❌ Ошибка: {e}")
            return False
    
    async def subscribe_batch(self, symbols_batch: List[str]) -> bool:
        """Подписка на батч пар"""
        if not symbols_batch:
            return False
        
        await self.rate_limiter.wait_if_needed()
        
        ws_symbols = [self.format_symbol_for_ws(s) for s in symbols_batch]
        topics = [f"publicTrade.{ws_symbol}" for ws_symbol in ws_symbols]
        
        subscribe_msg = {
            "op": "subscribe",
            "req_id": f"conn{self.connection_id}_batch_{int(time.time())}",
            "args": topics
        }
        
        logger.debug(f"[Bybit Conn {self.connection_id}] 📤 Подписка на {len(symbols_batch)} пар")
        
        try:
            if not self.ws or self.ws.closed:
                return False
            
            await self.ws.send_json(subscribe_msg)
            
            try:
                response = await asyncio.wait_for(self.ws.receive(), timeout=5.0)
                
                if response.type == aiohttp.WSMsgType.TEXT:
                    data = json.loads(response.data)
                    
                    # Проверяем, это ответ на подписку или данные о сделках
                    if data.get('op') == 'subscribe':
                        # Это ответ на подписку
                        if data.get('success'):
                            self.active_subscriptions.update(symbols_batch)
                            return True
                        else:
                            # Ошибка подписки
                            error_msg = data.get('ret_msg', data.get('msg', 'Неизвестная ошибка'))
                            error_code = data.get('retCode', data.get('code', 'N/A'))
                            logger.error(f"[Bybit Conn {self.connection_id}] ❌ Ошибка подписки: {error_msg} (код: {error_code})")
                            return False
                    elif data.get('topic', '').startswith('publicTrade.') and data.get('type') in ['snapshot', 'update']:
                        # Это данные о сделках - значит подписка успешна!
                        # Извлекаем символ из topic (например, "publicTrade.BTCUSDT" -> "BTC/USDT")
                        topic = data.get('topic', '')
                        ws_symbol = topic.replace('publicTrade.', '')
                        # Находим оригинальный символ из mapping
                        original_symbol = None
                        for sym, ws_sym in self.symbol_mapping.items():
                            if ws_sym == ws_symbol:
                                original_symbol = sym
                                break
                        
                        if original_symbol and original_symbol in symbols_batch:
                            # Подписка успешна, добавляем все пары из батча
                            self.active_subscriptions.update(symbols_batch)
                            return True
                        else:
                            # Это данные о сделках, но не из нашего батча - возможно, подписка уже была
                            # В любом случае, если приходят данные, значит подписка работает
                            self.active_subscriptions.update(symbols_batch)
                            return True
                    else:
                        # Неизвестный формат ответа
                        logger.warning(f"[Bybit Conn {self.connection_id}] ⚠️ Неизвестный формат ответа: {json.dumps(data, indent=2)}")
                        # Пробуем считать подписку успешной, если пришли какие-то данные
                        self.active_subscriptions.update(symbols_batch)
                        return True
                        
                elif response.type == aiohttp.WSMsgType.CLOSED:
                    return False
                else:
                    return False
                    
            except asyncio.TimeoutError:
                self.active_subscriptions.update(symbols_batch)
                return True
                
        except Exception as e:
            logger.error(f"[Bybit Conn {self.connection_id}] ❌ Ошибка подписки: {e}")
            return False
    
    async def process_trade_message(self, msg_data: dict):
        """Обработка сообщения о сделке от Bybit"""
        try:
            if 'topic' in msg_data and 'publicTrade.' in msg_data['topic']:
                ws_symbol = msg_data['topic'].replace('publicTrade.', '')
                
                for trade_data in msg_data.get('data', []):
                    # Находим оригинальный символ
                    symbol = None
                    for rest_symbol, ws_sym in self.symbol_mapping.items():
                        if ws_sym == ws_symbol:
                            symbol = rest_symbol
                            break
                    
                    if not symbol:
                        logger.debug(f"[Bybit Conn {self.connection_id}] ⚠️ Символ {ws_symbol} не найден в mapping")
                        continue
                    
                    # Преобразуем формат Bybit в общий формат
                    trade = {
                        'timestamp': trade_data['T'],
                        'price': float(trade_data['p']),
                        'amount': float(trade_data['v']),
                        'side': trade_data['S'].lower(),
                    }
                    
                    trade_value = trade['price'] * trade['amount']
                    trade['usdt_value'] = trade_value
                    
                    await self.process_trade(symbol, trade)
            
            elif msg_data.get('op') == 'pong':
                pass  # Игнорируем pong
            
        except Exception as e:
            logger.error(f"[Bybit Conn {self.connection_id}] Ошибка обработки сообщения: {e}")
    
    async def send_ping(self):
        """Отправка ping для Bybit"""
        while self.is_running:
            try:
                if self.ws and not self.ws.closed:
                    await self.ws.send_json({"op": "ping"})
                await asyncio.sleep(config.PING_INTERVAL)
            except Exception:
                break


class BybitMultiConnectionMonitor(BaseMultiConnectionMonitor):
    """Менеджер нескольких соединений для Bybit"""
    def __init__(self):
        super().__init__("Bybit")
    
    async def get_all_low_volume_pairs(self) -> List[str]:
        """Получение ВСЕХ пар с объемом <10M USDT с фильтрацией Binance"""
        # Логируем черный список
        blacklist = getattr(config, 'BLACKLIST_BYBIT', [])
        if blacklist:
            logger.info(f"[Bybit] 🚫 Черный список: {', '.join(blacklist)}")
        else:
            logger.info(f"[Bybit] 🚫 Черный список: пуст")
        
        logger.info("[Bybit] 🔍 Получаем пары с объемом <10M USDT...")
        
        if config.FILTER_BINANCE_PAIRS:
            self.binance_pairs = await self.get_binance_spot_pairs()
        
        exchange = ccxt.bybit()
        
        try:
            markets = exchange.load_markets()
            logger.info(f"[Bybit] Всего пар на Bybit: {len(markets)}")
            
            low_volume_pairs = []
            filtered_by_binance = 0
            filtered_by_volume = 0
            total_checked = 0
            
            for symbol, market in markets.items():
                if not (market['spot'] and market['quote'] == 'USDT' and market['active']):
                    continue
                
                total_checked += 1
                
                if total_checked % 100 == 0:
                    logger.info(f"[Bybit] Проверено {total_checked} пар...")
                
                if config.FILTER_BINANCE_PAIRS and symbol in self.binance_pairs:
                    filtered_by_binance += 1
                    continue
                
                # Исключаем пары из черного списка
                blacklist = getattr(config, 'BLACKLIST_BYBIT', [])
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
            logger.error(f"[Bybit] ❌ Ошибка получения пар: {e}")
            return []
    
    def create_connection(self, connection_id: int, rate_limiter: RateLimiter, monitor):
        """Создание соединения для Bybit"""
        return BybitWebSocketConnection(connection_id, rate_limiter, monitor)


