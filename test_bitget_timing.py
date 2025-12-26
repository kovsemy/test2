"""
Тестовый скрипт для анализа времени между человеческими сделками на Bitget
Подписывается только на BSV/USDT и логирует сделки ~1.1$ для анализа интервалов
"""
import asyncio
import aiohttp
import json
import logging
import time
from datetime import datetime
from typing import List, Optional
from collections import deque
import statistics

# Настройка логирования
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    datefmt='%H:%M:%S'
)
logger = logging.getLogger(__name__)

BITGET_WS_URL = "wss://ws.bitget.com/v2/ws/public"
SYMBOL = "BSV/USDT"
WS_SYMBOL = "BSVUSDT"
TARGET_VALUE = 1.1  # Целевое значение сделки
VALUE_TOLERANCE = 0.2  # Допустимое отклонение (±0.2$)


class BitgetTimingAnalyzer:
    def __init__(self):
        self.session: Optional[aiohttp.ClientSession] = None
        self.ws: Optional[aiohttp.ClientWSConnection] = None
        self.is_running = False
        self.trades: List[dict] = []  # Все подходящие сделки
        self.intervals: List[float] = []  # Интервалы между сделками
        self.last_trade_time: Optional[float] = None
        
    async def connect(self) -> bool:
        """Подключение к WebSocket"""
        try:
            logger.info("🔗 Подключаюсь к Bitget WebSocket...")
            self.session = aiohttp.ClientSession()
            self.ws = await self.session.ws_connect(
                BITGET_WS_URL,
                heartbeat=30,
                autoping=False
            )
            logger.info("✅ Подключено")
            return True
        except Exception as e:
            logger.error(f"❌ Ошибка подключения: {e}")
            return False
    
    async def subscribe(self) -> bool:
        """Подписка на BSV/USDT"""
        try:
            subscription_msg = {
                "op": "subscribe",
                "args": [{
                    "instType": "SPOT",
                    "channel": "trade",
                    "instId": WS_SYMBOL
                }]
            }
            
            logger.info(f"📤 Подписка на {SYMBOL}...")
            await self.ws.send_json(subscription_msg)
            
            # Ждем подтверждение
            response = await asyncio.wait_for(self.ws.receive(), timeout=5.0)
            
            if response.type == aiohttp.WSMsgType.TEXT:
                data = json.loads(response.data)
                if data.get('event') == 'subscribe':
                    logger.info(f"✅ Подписка успешна на {SYMBOL}")
                    return True
                elif data.get('event') == 'error':
                    logger.error(f"❌ Ошибка подписки: {data.get('msg', 'Неизвестная ошибка')}")
                    return False
            
            return True
        except Exception as e:
            logger.error(f"❌ Ошибка подписки: {e}")
            return False
    
    def is_target_trade(self, trade_value: float) -> bool:
        """Проверка, подходит ли сделка по значению"""
        return abs(trade_value - TARGET_VALUE) <= VALUE_TOLERANCE
    
    def process_trade(self, trade_data: dict):
        """Обработка сделки"""
        try:
            price = float(trade_data.get('price', 0))
            size = float(trade_data.get('size', 0))
            side = trade_data.get('side', 'buy')
            ts = trade_data.get('ts')
            
            if price <= 0 or size <= 0:
                return
            
            # Конвертируем timestamp
            if isinstance(ts, str):
                timestamp_ms = int(ts)
            else:
                timestamp_ms = int(ts) if ts else int(time.time() * 1000)
            
            trade_value = price * size
            
            # Фильтруем по целевому значению
            if not self.is_target_trade(trade_value):
                return
            
            timestamp_sec = timestamp_ms / 1000.0
            current_time_str = datetime.fromtimestamp(timestamp_sec).strftime('%H:%M:%S.%f')[:-3]
            
            # Вычисляем интервал от предыдущей сделки
            interval = None
            if self.last_trade_time is not None:
                interval = timestamp_sec - self.last_trade_time
                self.intervals.append(interval)
            
            trade_info = {
                'timestamp': timestamp_sec,
                'timestamp_ms': timestamp_ms,
                'price': price,
                'size': size,
                'value': trade_value,
                'side': side,
                'interval': interval
            }
            
            self.trades.append(trade_info)
            self.last_trade_time = timestamp_sec
            
            # Логируем сделку
            interval_str = f" | Интервал: {interval:.3f}с" if interval is not None else " | Первая сделка"
            logger.info(
                f"💰 {current_time_str} | {side.upper():4s} | "
                f"Цена: {price:8.4f} | Объем: {size:8.4f} | "
                f"Значение: {trade_value:.2f}${interval_str}"
            )
            
            # Показываем статистику каждые 5 сделок
            if len(self.trades) % 5 == 0 and len(self.intervals) > 0:
                self.print_statistics()
                
        except Exception as e:
            logger.error(f"❌ Ошибка обработки сделки: {e}")
    
    def print_statistics(self):
        """Вывод статистики по интервалам"""
        if len(self.intervals) == 0:
            return
        
        intervals = self.intervals[-10:]  # Последние 10 интервалов
        
        avg_interval = statistics.mean(intervals)
        median_interval = statistics.median(intervals)
        min_interval = min(intervals)
        max_interval = max(intervals)
        
        if len(intervals) > 1:
            stdev_interval = statistics.stdev(intervals)
        else:
            stdev_interval = 0
        
        logger.info("=" * 80)
        logger.info(f"📊 СТАТИСТИКА (последние {len(intervals)} интервалов):")
        logger.info(f"   Всего сделок: {len(self.trades)}")
        logger.info(f"   Средний интервал: {avg_interval:.3f}с")
        logger.info(f"   Медианный интервал: {median_interval:.3f}с")
        logger.info(f"   Мин. интервал: {min_interval:.3f}с")
        logger.info(f"   Макс. интервал: {max_interval:.3f}с")
        logger.info(f"   Стандартное отклонение: {stdev_interval:.3f}с")
        logger.info("=" * 80)
    
    async def listen(self):
        """Прослушивание сообщений"""
        self.is_running = True
        message_count = 0
        
        try:
            while self.is_running:
                msg = await self.ws.receive()
                
                if msg.type == aiohttp.WSMsgType.TEXT:
                    try:
                        data = json.loads(msg.data)
                        message_count += 1
                        
                        # Обрабатываем только trade сообщения
                        if data.get('action') in ['snapshot', 'update']:
                            arg = data.get('arg', {})
                            if arg.get('channel') == 'trade' and arg.get('instId') == WS_SYMBOL:
                                trades_data = data.get('data', [])
                                for trade_data in trades_data:
                                    self.process_trade(trade_data)
                        
                        # Обрабатываем ping/pong
                        elif data.get('event') == 'pong':
                            pass
                        
                    except json.JSONDecodeError:
                        logger.warning(f"⚠️ Не удалось распарсить JSON: {msg.data}")
                    except Exception as e:
                        logger.error(f"❌ Ошибка обработки сообщения: {e}")
                
                elif msg.type == aiohttp.WSMsgType.ERROR:
                    logger.error(f"❌ Ошибка WebSocket: {msg.data}")
                    break
                
                elif msg.type == aiohttp.WSMsgType.CLOSED:
                    logger.warning("🔌 Соединение закрыто")
                    break
                    
        except Exception as e:
            logger.error(f"❌ Ошибка в listen: {e}")
            import traceback
            logger.error(traceback.format_exc())
        finally:
            self.is_running = False
    
    async def send_ping(self):
        """Отправка ping"""
        while self.is_running:
            try:
                await asyncio.sleep(15)
                if self.ws and not self.ws.closed:
                    ping_msg = {"op": "ping"}
                    await self.ws.send_json(ping_msg)
            except Exception as e:
                logger.error(f"❌ Ошибка ping: {e}")
                break
    
    async def run(self):
        """Запуск анализатора"""
        try:
            if not await self.connect():
                return
            
            if not await self.subscribe():
                return
            
            # Запускаем ping в фоне
            ping_task = asyncio.create_task(self.send_ping())
            
            logger.info("=" * 80)
            logger.info(f"🎯 МОНИТОРИНГ {SYMBOL}")
            logger.info(f"💰 Целевое значение: ${TARGET_VALUE:.2f} (±${VALUE_TOLERANCE:.2f})")
            logger.info("=" * 80)
            logger.info("Начинайте покупать по ~1.1$ и наблюдайте за интервалами между сделками")
            logger.info("=" * 80)
            
            # Запускаем прослушивание
            await self.listen()
            
        except KeyboardInterrupt:
            logger.info("\n⏹️ Остановка...")
        except Exception as e:
            logger.error(f"❌ Ошибка: {e}")
            import traceback
            logger.error(traceback.format_exc())
        finally:
            self.is_running = False
            if self.ws:
                await self.ws.close()
            if self.session:
                await self.session.close()
            
            # Финальная статистика
            if len(self.intervals) > 0:
                logger.info("\n" + "=" * 80)
                logger.info("📊 ФИНАЛЬНАЯ СТАТИСТИКА:")
                logger.info(f"   Всего сделок: {len(self.trades)}")
                logger.info(f"   Всего интервалов: {len(self.intervals)}")
                
                if len(self.intervals) > 0:
                    logger.info(f"   Средний интервал: {statistics.mean(self.intervals):.3f}с")
                    logger.info(f"   Медианный интервал: {statistics.median(self.intervals):.3f}с")
                    logger.info(f"   Мин. интервал: {min(self.intervals):.3f}с")
                    logger.info(f"   Макс. интервал: {max(self.intervals):.3f}с")
                    if len(self.intervals) > 1:
                        logger.info(f"   Стандартное отклонение: {statistics.stdev(self.intervals):.3f}с")
                
                logger.info("=" * 80)


async def main():
    analyzer = BitgetTimingAnalyzer()
    await analyzer.run()


if __name__ == "__main__":
    asyncio.run(main())



