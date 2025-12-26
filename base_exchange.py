import asyncio
import aiohttp
import json
import logging
from datetime import datetime
from collections import defaultdict
import time
from typing import List, Dict, Set
import random
from abc import ABC, abstractmethod

import config

logger = logging.getLogger(__name__)


class RateLimiter:
    """Rate limiter для контроля скорости подписок"""
    def __init__(self, max_per_minute: int):
        self.max_per_minute = max_per_minute
        self.requests = []
        
    async def wait_if_needed(self):
        now = time.time()
        self.requests = [t for t in self.requests if now - t < 60]
        
        if len(self.requests) >= self.max_per_minute:
            oldest = self.requests[0]
            wait_time = 60 - (now - oldest) + 0.1
            if wait_time > 0:
                await asyncio.sleep(wait_time)
        
        self.requests.append(time.time())
        
    def get_requests_per_minute(self):
        now = time.time()
        self.requests = [t for t in self.requests if now - t < 60]
        return len(self.requests)


class BaseWebSocketConnection(ABC):
    """Базовый класс для WebSocket соединения"""
    def __init__(self, connection_id: int, rate_limiter: RateLimiter, exchange_name: str, monitor=None):
        self.connection_id = connection_id
        self.exchange_name = exchange_name
        self.ws = None
        self.session = None
        self.rate_limiter = rate_limiter
        self.is_running = True
        self.active_subscriptions = set()
        self.trade_history = defaultdict(list)
        self.cooldown_end = {}  # Cooldown сбрасывается при каждом перезапуске
        self.last_logged_cooldown = {}  # Отслеживание последнего залогированного времени cooldown для предотвращения дублирования
        self.analyzing_symbols = set()  # Множество символов, которые сейчас анализируются (для предотвращения одновременного анализа)
        self.process_locks = {}  # Блокировки для обработки сделок по каждой паре (предотвращение race condition)
        self._process_locks_lock = None  # Блокировка для атомарного создания process_locks (инициализируется лениво)
        self.symbol_mapping = {}
        self.pair_volumes = {}
        self.monitor = monitor  # Ссылка на monitor для глобального cooldown
        self.failed_pairs = []  # Список пар, на которые не удалось подписаться (для fallback механизма)
    
    @property
    def process_locks_lock(self):
        """Ленивая инициализация блокировки для process_locks"""
        if self._process_locks_lock is None:
            self._process_locks_lock = asyncio.Lock()
        return self._process_locks_lock
    
    @abstractmethod
    def format_symbol_for_ws(self, symbol: str) -> str:
        """Форматирование символа для WebSocket подписки"""
        pass
    
    @abstractmethod
    def format_symbol_for_display(self, symbol: str) -> str:
        """Форматирование символа для отображения"""
        pass
    
    @abstractmethod
    async def connect(self) -> bool:
        """Подключение к WebSocket"""
        pass
    
    @abstractmethod
    async def subscribe_batch(self, symbols_batch: List[str]) -> bool:
        """Подписка на батч пар"""
        pass
    
    @abstractmethod
    async def process_trade_message(self, msg_data: dict):
        """Обработка сообщения о сделке (разные биржи имеют разный формат)"""
        pass
    
    @abstractmethod
    async def send_ping(self):
        """Отправка ping (разные биржи могут требовать разный формат)"""
        pass
    
    async def check_cooldown(self, symbol: str) -> bool:
        if symbol in self.cooldown_end:
            if time.time() < self.cooldown_end[symbol]:
                remaining = int((self.cooldown_end[symbol] - time.time()) / 60)
                # Логируем только если оставшееся время изменилось (переход на новую минуту)
                if symbol not in self.last_logged_cooldown or self.last_logged_cooldown[symbol] != remaining:
                    logger.info(f"[{self.exchange_name} Conn {self.connection_id}] ⏳ {symbol} в cooldown, осталось {remaining} мин")
                    self.last_logged_cooldown[symbol] = remaining
                return False
            else:
                del self.cooldown_end[symbol]
                # Удаляем из отслеживания, когда cooldown закончился
                if symbol in self.last_logged_cooldown:
                    del self.last_logged_cooldown[symbol]
        return True
    
    async def process_trade(self, symbol: str, trade_data: dict):
        """Обработка сделки (общая логика)"""
        # Получаем или создаем блокировку для этой пары (атомарно)
        async with self.process_locks_lock:
            if symbol not in self.process_locks:
                self.process_locks[symbol] = asyncio.Lock()
            lock = self.process_locks[symbol]
        
        # Используем блокировку для предотвращения одновременной обработки сделок одной пары
        async with lock:
            try:
                if not await self.check_cooldown(symbol):
                    logger.debug(f"[{self.exchange_name} Conn {self.connection_id}] ⏳ {symbol} в cooldown")
                    return
                
                # Извлечение данных зависит от биржи, поэтому это делается в process_trade_message
                trade_value = trade_data.get('usdt_value', 0)
                
                if trade_value < config.MIN_TRADE_VALUE or trade_value > config.MAX_TRADE_VALUE:
                    logger.debug(f"[{self.exchange_name} Conn {self.connection_id}] ❌ {symbol}: значение {trade_value:.2f}$ вне диапазона [{config.MIN_TRADE_VALUE}, {config.MAX_TRADE_VALUE}]")
                    return
                
                # Логируем все подходящие сделки для отладки
                logger.debug(f"[{self.exchange_name} Conn {self.connection_id}] ✅ {symbol}: сделка {trade_value:.2f}$ прошла фильтры")
                
                current_time = time.time() * 1000
                time_threshold = current_time - (config.TIME_WINDOW * 1000)
                
                history = self.trade_history.get(symbol, [])
                old_count = len(history)
                history = [t for t in history if t['timestamp'] >= time_threshold]
                removed_count = old_count - len(history)
                if removed_count > 0:
                    logger.debug(f"[{self.exchange_name} Conn {self.connection_id}] 🗑️ {symbol}: удалено {removed_count} старых сделок")
                
                history.append(trade_data)
                self.trade_history[symbol] = history
                
                rounded_value = round(trade_value, config.VALUE_PRECISION)
                
                # Проверяем, нужно ли запускать анализ
                # Анализ запускается только если достигли TRADES_COUNT сделок И анализ еще не выполняется
                if len(history) >= config.TRADES_COUNT and symbol not in self.analyzing_symbols:
                    await self.analyze_trades(symbol, history)
                
            except Exception as e:
                logger.error(f"[{self.exchange_name} Conn {self.connection_id}] Ошибка обработки: {e}")
                import traceback
                logger.error(traceback.format_exc())
    
    async def analyze_trades(self, symbol: str, trades: List[dict]):
        """Анализ сделок (общая логика)"""
        if len(trades) < config.TRADES_COUNT:
            return
        
        # Проверяем, не анализируется ли уже эта пара (предотвращение одновременного анализа)
        if symbol in self.analyzing_symbols:
            logger.debug(f"[{self.exchange_name} Conn {self.connection_id}] ⏳ {symbol}: анализ уже выполняется, пропускаем")
            return
        
        # Проверяем локальный cooldown ПЕРЕД анализом, чтобы избежать повторного анализа
        if not await self.check_cooldown(symbol):
            return
        
        # Устанавливаем флаг, что анализ начался
        self.analyzing_symbols.add(symbol)
        
        try:
            from collections import defaultdict
            value_groups = defaultdict(list)
            for trade in trades:
                rounded_value = round(trade['usdt_value'], config.VALUE_PRECISION)
                value_groups[rounded_value].append(trade)
            
            # Логируем только если есть потенциальные группы
            if len(value_groups) > 0:
                max_group_size = max(len(trades_in_group) for trades_in_group in value_groups.values())
                if max_group_size >= config.TRADES_COUNT:
                    # Логируем только если много групп (возможно проблема)
                    if len(value_groups) > 10:
                        logger.debug(f"[{self.exchange_name} Conn {self.connection_id}] 🔍 {symbol}: {len(trades)} сделок, {len(value_groups)} групп")
            
            # Проверяем каждую группу на наличие 10 сделок в окне 10 секунд
            # Сортируем группы по количеству сделок (от большего к меньшему)
            sorted_groups = sorted(value_groups.items(), key=lambda x: len(x[1]), reverse=True)
            
            for usdt_value, trades_in_group in sorted_groups:
                # Сортируем по времени
                trades_in_group.sort(key=lambda x: x['timestamp'])
                
                # Ищем последовательность из TRADES_COUNT сделок в окне TIME_WINDOW
                # Используем скользящее окно
                found_pattern = False
                
                if len(trades_in_group) >= config.TRADES_COUNT:
                    # Если в группе достаточно сделок, ищем последовательность
                    for i in range(len(trades_in_group) - config.TRADES_COUNT + 1):
                        window_trades = trades_in_group[i:i + config.TRADES_COUNT]
                        first_time = window_trades[0]['timestamp']
                        last_time = window_trades[-1]['timestamp']
                        time_diff = (last_time - first_time) / 1000  # в секундах
                        
                        if (last_time - first_time) <= config.TIME_WINDOW * 1000:
                            # Проверяем минимальное время выполнения паттерна (для фильтрации ботовых сделок)
                            if time_diff < config.MIN_PATTERN_DURATION:
                                logger.debug(f"[{self.exchange_name} Conn {self.connection_id}] ⚠️ {symbol}: паттерн слишком быстрый ({time_diff:.2f}с < {config.MIN_PATTERN_DURATION}с), пропускаем")
                                continue
                            
                            # Проверяем минимальный интервал между соседними сделками (физический лимит для человеческих кликов)
                            has_too_fast_interval = False
                            for j in range(len(window_trades) - 1):
                                current_time = window_trades[j]['timestamp']
                                next_time = window_trades[j + 1]['timestamp']
                                interval = (next_time - current_time) / 1000  # в секундах
                                
                                if interval < config.MIN_TRADE_INTERVAL:
                                    logger.debug(f"[{self.exchange_name} Conn {self.connection_id}] ⚠️ {symbol}: интервал между сделками слишком мал ({interval:.3f}с < {config.MIN_TRADE_INTERVAL}с), пропускаем")
                                    has_too_fast_interval = True
                                    break
                            
                            if has_too_fast_interval:
                                continue
                            
                            logger.info(f"[{self.exchange_name} Conn {self.connection_id}] ✅ УСЛОВИЕ ВЫПОЛНЕНО! {len(window_trades)} сделок по {usdt_value:.1f}$ за {time_diff:.2f}с")
                            
                            # Формируем детальный лог о сделках паттерна
                            pattern_details = []
                            for j in range(len(window_trades)):
                                trade = window_trades[j]
                                trade_value_str = f"{trade['usdt_value']:.2f}$"
                                
                                if j < len(window_trades) - 1:
                                    # Вычисляем интервал до следующей сделки
                                    current_time = trade['timestamp']
                                    next_time = window_trades[j + 1]['timestamp']
                                    interval = (next_time - current_time) / 1000  # в секундах
                                    pattern_details.append(f"{trade_value_str} (интервал: {interval:.3f}с)")
                                else:
                                    # Последняя сделка без интервала
                                    pattern_details.append(trade_value_str)
                            
                            logger.info(f"[{self.exchange_name} Conn {self.connection_id}] 📊 Сделки этого паттерна: [{', '.join(pattern_details)}]")
                            logger.info(f"[{self.exchange_name} Conn {self.connection_id}] 📤 Отправка уведомления в Telegram...")
                            
                            # Отправляем уведомление (внутри send_alert устанавливается глобальный cooldown)
                            alert_sent = await self.send_alert(symbol, usdt_value, window_trades)
                            
                            # Устанавливаем локальный cooldown только если уведомление было отправлено
                            if alert_sent:
                                self.cooldown_end[symbol] = time.time() + (config.COOLDOWN_MINUTES * 60)
                                logger.info(f"[{self.exchange_name} Conn {self.connection_id}] ⏳ {symbol} в кд на {config.COOLDOWN_MINUTES} мин")
                                self.trade_history[symbol] = []
                            else:
                                logger.warning(f"[{self.exchange_name} Conn {self.connection_id}] ⚠️ Уведомление не отправлено (глобальный cooldown)")
                            
                            found_pattern = True
                            break
                    
                    if not found_pattern:
                        pass  # Не логируем, если паттерн не найден
                else:
                    pass  # Не логируем, если в группе недостаточно сделок
                
                # Если нашли паттерн, прекращаем проверку других групп
                if found_pattern:
                    break
        finally:
            # Удаляем флаг анализа после завершения
            self.analyzing_symbols.discard(symbol)
    
    async def check_global_alert_cooldown(self, symbol: str) -> bool:
        """Проверка глобального cooldown для предотвращения дублирования уведомлений (атомарная операция)"""
        if not self.monitor:
            return True  # Если нет monitor, пропускаем проверку
        
        # Используем блокировку для атомарной проверки и установки cooldown
        async with self.monitor.alert_lock:
            current_time = time.time()
            alert_key = f"{self.exchange_name}:{symbol}"
            
            # Проверяем, не было ли уже отправлено уведомление для этой пары в последние 5 секунд
            if alert_key in self.monitor.recent_alerts:
                last_alert_time = self.monitor.recent_alerts[alert_key]
                time_since_last = current_time - last_alert_time
                if time_since_last < 5:  # 5 секунд для предотвращения дублирования
                    logger.warning(f"[{self.exchange_name} Conn {self.connection_id}] ⏳ {symbol}: глобальный cooldown (дублирование предотвращено, прошло {time_since_last:.2f}с с последнего уведомления)")
                    return False
            
            # Устанавливаем время последнего уведомления (атомарно)
            self.monitor.recent_alerts[alert_key] = current_time
            
            # Очищаем старые записи (старше 1 минуты)
            cutoff_time = current_time - 60
            self.monitor.recent_alerts = {
                k: v for k, v in self.monitor.recent_alerts.items() 
                if v > cutoff_time
            }
            
            return True
    
    async def send_alert(self, symbol: str, usdt_value: float, trades: List[dict]) -> bool:
        """Отправка уведомления в Telegram. Возвращает True если уведомление отправлено, False если заблокировано cooldown"""
        # Проверяем глобальный cooldown для предотвращения дублирования
        if not await self.check_global_alert_cooldown(symbol):
            logger.warning(f"[{self.exchange_name} Conn {self.connection_id}] ⚠️ {symbol}: уведомление заблокировано глобальным cooldown")
            return False
        
        first_time = datetime.fromtimestamp(trades[0]['timestamp'] / 1000).strftime('%H:%M:%S')
        last_time = datetime.fromtimestamp(trades[-1]['timestamp'] / 1000).strftime('%H:%M:%S')
        
        last_side = trades[-1]['side']
        side_icon = "🟢" if last_side == 'buy' else "🔴"
        
        total_value = sum(t['usdt_value'] for t in trades)
        pair_volume = self.pair_volumes.get(symbol, 0)
        
        display_symbol = self.format_symbol_for_display(symbol)
        
        # Эмодзи для каждой биржи
        exchange_emojis = {
            "MEXC": "💙💙💙",
            "Bybit": "💛💛💛",
            "Bitget": "🩵🩵🩵",
            "Gate.io": "💚💚💚"
        }
        exchange_emoji = exchange_emojis.get(self.exchange_name, "")
        exchange_display = f"{self.exchange_name}{exchange_emoji}" if exchange_emoji else self.exchange_name
        
        message = (
            f"{side_icon} **ПАТТЕРН ОБНАРУЖЕН!**\n"
            f"**Биржа:** {exchange_display}\n"
            f"**Соединение:** #{self.connection_id}\n"
            f"**Пара:** `{display_symbol}`\n"
            f"**Условие:** {config.TRADES_COUNT} сделки ~{usdt_value:.2f}$ за {config.TIME_WINDOW}с\n"
            f"**Диапазон:** ${config.MIN_TRADE_VALUE:.1f}-${config.MAX_TRADE_VALUE:.1f}\n"
            f"**Время:** {first_time} - {last_time}\n"
            f"**Кол-во сделок:** {len(trades)}\n"
            f"**Общий объем:** {total_value:.2f}$\n"
            f"**Объем 24ч пары:** {pair_volume:,.0f}$\n"
            f"**Кд:** {config.COOLDOWN_MINUTES} минут\n"
            f"⏰ {datetime.now().strftime('%H:%M:%S')}"
        )
        
        try:
            async with aiohttp.ClientSession() as session:
                url = f"https://api.telegram.org/bot{config.TELEGRAM_BOT_TOKEN}/sendMessage"
                payload = {
                    'chat_id': config.TELEGRAM_CHAT_ID,
                    'text': message,
                    'parse_mode': 'Markdown'
                }
                async with session.post(url, json=payload) as response:
                    if response.status == 200:
                        logger.info(f"[{self.exchange_name} Conn {self.connection_id}] 📨 Уведомление: {symbol}")
                        return True
                    else:
                        error_text = await response.text()
                        logger.error(f"Ошибка Telegram: {error_text}")
                        return False
        except Exception as e:
            logger.error(f"Ошибка отправки: {e}")
            return False
    
    async def subscribe_to_pairs(self, pairs: List[str]) -> bool:
        """Подписка на список пар (общая логика)"""
        if not pairs:
            return False
        
        total_batches = (len(pairs) + config.MAX_SUBSCRIPTIONS_PER_BATCH - 1) // config.MAX_SUBSCRIPTIONS_PER_BATCH
        
        successful = 0
        failed = 0
        for batch_num in range(total_batches):
            start_idx = batch_num * config.MAX_SUBSCRIPTIONS_PER_BATCH
            end_idx = min((batch_num + 1) * config.MAX_SUBSCRIPTIONS_PER_BATCH, len(pairs))
            batch = pairs[start_idx:end_idx]
            
            if await self.subscribe_batch(batch):
                successful += 1
            else:
                failed += 1
                logger.warning(f"[{self.exchange_name} Conn {self.connection_id}] ⚠️ Не удалось подписаться на батч {batch_num + 1}/{total_batches} ({len(batch)} пар)")
            
            # Логируем прогресс каждые 100 пар или при достижении кратных 100
            current_count = len(self.active_subscriptions)
            if current_count % 100 == 0 or (current_count >= len(pairs) - 10 and current_count < len(pairs) + 10):
                logger.info(f"[{self.exchange_name}] Подключаем пары: {current_count}")
            
            if batch_num < total_batches - 1:
                await asyncio.sleep(config.BATCH_DELAY)
        
        if failed > 0:
            logger.warning(f"[{self.exchange_name} Conn {self.connection_id}] ⚠️ Подписка завершена: успешно {successful}/{total_batches} батчей, ошибок {failed}, подписано {len(self.active_subscriptions)}/{len(pairs)} пар")
        
        return len(self.active_subscriptions) > 0
    
    async def listen(self):
        """Прослушивание сообщений (общая логика)"""
        try:
            async for msg in self.ws:
                if not self.is_running:
                    break
                
                if msg.type == aiohttp.WSMsgType.TEXT:
                    data = json.loads(msg.data)
                    await self.process_trade_message(data)
                
                elif msg.type == aiohttp.WSMsgType.CLOSED:
                    logger.warning(f"[{self.exchange_name} Conn {self.connection_id}] 🔌 Соединение закрыто")
                    break
                    
        except Exception as e:
            logger.error(f"[{self.exchange_name} Conn {self.connection_id}] Ошибка чтения: {e}")
    
    async def cleanup(self):
        """Очистка"""
        try:
            if self.ws and not self.ws.closed:
                await self.ws.close()
            if self.session:
                await self.session.close()
        except:
            pass
    
    async def run(self, pairs: List[str]):
        """Запуск соединения (общая логика)"""
        for symbol in pairs:
            ws_symbol = self.format_symbol_for_ws(symbol)
            self.symbol_mapping[symbol] = ws_symbol
        
        while self.is_running:
            try:
                if not await self.connect():
                    await asyncio.sleep(config.RECONNECT_DELAY)
                    continue
                
                if not await self.subscribe_to_pairs(pairs):
                    await self.cleanup()
                    await asyncio.sleep(config.RECONNECT_DELAY)
                    continue
                
                ping_task = asyncio.create_task(self.send_ping())
                
                logger.info(f"[{self.exchange_name}] Соединение #{self.connection_id} создано, слушаем {len(self.active_subscriptions)} монет")
                
                await self.listen()
                
                ping_task.cancel()
                await self.cleanup()
                
                logger.warning(f"[{self.exchange_name} Conn {self.connection_id}] 🔄 Переподключаемся...")
                await asyncio.sleep(config.RECONNECT_DELAY)
                
            except KeyboardInterrupt:
                self.is_running = False
                break
            except Exception as e:
                logger.error(f"[{self.exchange_name} Conn {self.connection_id}] Критическая ошибка: {e}")
                await asyncio.sleep(config.RECONNECT_DELAY)
        
        await self.cleanup()


class BaseMultiConnectionMonitor(ABC):
    """Базовый класс для менеджера нескольких соединений"""
    def __init__(self, exchange_name: str):
        self.exchange_name = exchange_name
        self.all_pairs = []
        self.pair_volumes = {}
        self.connections = []
        self.is_running = True
        self.binance_pairs = set()
        self.recent_alerts = {}  # Глобальный словарь для предотвращения дублирования уведомлений
        self._alert_lock = None  # Блокировка для атомарной проверки и установки cooldown (инициализируется лениво)
        self._ready_event = None  # Событие готовности биржи (инициализируется лениво)
    
    @property
    def alert_lock(self):
        """Ленивая инициализация блокировки (после запуска event loop)"""
        if self._alert_lock is None:
            self._alert_lock = asyncio.Lock()
        return self._alert_lock
    
    @property
    def ready_event(self):
        """Ленивая инициализация события готовности (после запуска event loop)"""
        if self._ready_event is None:
            self._ready_event = asyncio.Event()
        return self._ready_event
    
    def get_max_connections(self, pairs_count: int = 0) -> int:
        """Получение количества соединений для биржи"""
        # Определяем настройку для конкретной биржи
        if self.exchange_name == "Bybit":
            max_conn = config.MAX_CONNECTIONS_BYBIT
        elif self.exchange_name == "Gate.io":
            max_conn = config.MAX_CONNECTIONS_GATE
        elif self.exchange_name == "MEXC":
            max_conn = config.MAX_CONNECTIONS_MEXC
        elif self.exchange_name == "Bitget":
            max_conn = config.MAX_CONNECTIONS_BITGET
        else:
            max_conn = config.MAX_CONNECTIONS
        
        # Если настройка = 0, используем автоматический расчет
        if max_conn == 0 and config.AUTO_CALCULATE_CONNECTIONS and pairs_count > 0:
            calculated = max(1, (pairs_count + config.PAIRS_PER_CONNECTION - 1) // config.PAIRS_PER_CONNECTION)
            logger.info(f"[{self.exchange_name}] 📊 Автоматический расчет: {pairs_count} пар / {config.PAIRS_PER_CONNECTION} пар на соединение = {calculated} соединений")
            return calculated
        elif max_conn == 0:
            # Fallback на старую настройку
            return config.MAX_CONNECTIONS if config.MAX_CONNECTIONS > 0 else 3
        else:
            return max_conn
    
    async def get_binance_spot_pairs(self) -> Set[str]:
        """Получение всех спотовых пар с Binance"""
        logger.info("🔍 Получаем пары с Binance Spot...")
        
        try:
            import ccxt
            exchange = ccxt.binance()
            markets = exchange.load_markets()
            
            binance_pairs = set()
            for symbol, market in markets.items():
                if market['spot'] and market['active'] and '/USDT' in symbol:
                    binance_pairs.add(symbol)
            
            logger.info(f"✅ Найдено {len(binance_pairs)} пар на Binance Spot")
            return binance_pairs
            
        except Exception as e:
            logger.error(f"❌ Ошибка получения пар с Binance: {e}")
            return set()
    
    @abstractmethod
    async def get_all_low_volume_pairs(self) -> List[str]:
        """Получение всех пар с объемом <10M USDT"""
        pass
    
    @abstractmethod
    def create_connection(self, connection_id: int, rate_limiter: RateLimiter, monitor):
        """Создание соединения для конкретной биржи"""
        pass
    
    def distribute_pairs(self, all_pairs: List[str]) -> List[List[str]]:
        """Распределяем пары по соединениям"""
        if not all_pairs:
            return []
        
        shuffled = all_pairs.copy()
        random.shuffle(shuffled)
        
        num_connections = len(self.connections)
        if num_connections == 0:
            logger.error(f"[{self.exchange_name}] ❌ Нет соединений для распределения пар")
            return []
        
        # Определяем максимальное количество пар на соединение для конкретной биржи
        max_pairs_per_conn = None
        if self.exchange_name == "MEXC":
            max_pairs_per_conn = 40  # MEXC реальный лимит ~50-60 подписок на соединение, используем 40 для безопасности
        elif self.exchange_name == "Gate.io":
            max_pairs_per_conn = 80  # Gate.io лимит подписок на соединение
        
        result = [[] for _ in range(num_connections)]
        
        # Равномерное распределение всех пар по всем соединениям (round-robin)
        # Это гарантирует, что каждое соединение получит примерно одинаковое количество пар
        for i, pair in enumerate(shuffled):
            conn_idx = i % num_connections
            result[conn_idx].append(pair)
        
        # Если есть лимит и какое-то соединение превышает его, предупреждаем
        if max_pairs_per_conn:
            for i, batch in enumerate(result):
                if len(batch) > max_pairs_per_conn:
                    logger.warning(
                        f"[{self.exchange_name}] ⚠️ Соединение #{i+1} получило {len(batch)} пар, "
                        f"что превышает рекомендуемый лимит {max_pairs_per_conn}. "
                        f"Может потребоваться больше соединений."
                    )
        
        # Обновляем pair_volumes для всех соединений
        for i, batch in enumerate(result):
            
            for conn in self.connections:
                if hasattr(conn, 'pair_volumes'):
                    for symbol in batch:
                        if symbol in self.pair_volumes:
                            conn.pair_volumes[symbol] = self.pair_volumes[symbol]
        
        # Логируем распределение
        logger.info(f"[{self.exchange_name}] 📊 Распределение {len(shuffled)} пар по {num_connections} соединениям:")
        for i, batch in enumerate(result, 1):
            logger.info(f"[{self.exchange_name}]   Соединение #{i}: {len(batch)} пар")
        
        return result
    
    async def update_pairs_list(self):
        """Обновление списка пар (добавление новых, удаление вышедших за диапазон)"""
        if not config.AUTO_UPDATE_PAIRS:
            return
        
        try:
            logger.info(f"[{self.exchange_name}] 🔄 Обновление списка пар...")
            new_pairs = await self.get_all_low_volume_pairs()
            new_pairs_set = set(new_pairs)
            current_pairs_set = set(self.all_pairs)
            
            # Находим новые пары для добавления
            pairs_to_add = new_pairs_set - current_pairs_set
            
            # Находим пары для удаления (вышли за диапазон объемов)
            pairs_to_remove = set()
            for pair in current_pairs_set:
                if pair not in new_pairs_set:
                    # Проверяем, действительно ли пара вышла за диапазон
                    volume = self.pair_volumes.get(pair, 0)
                    if volume > config.MAX_DAILY_VOLUME or (config.MIN_DAILY_VOLUME > 0 and volume < config.MIN_DAILY_VOLUME):
                        pairs_to_remove.add(pair)
            
            if pairs_to_add:
                logger.info(f"[{self.exchange_name}] ➕ Найдено {len(pairs_to_add)} новых пар для добавления")
                # Распределяем новые пары по соединениям
                new_pairs_list = list(pairs_to_add)
                random.shuffle(new_pairs_list)
                
                # Группируем пары по соединениям
                pairs_by_conn = [[] for _ in range(len(self.connections))]
                for i, pair in enumerate(new_pairs_list):
                    conn_idx = i % len(self.connections)
                    pairs_by_conn[conn_idx].append(pair)
                
                # Подписываемся батчами на каждое соединение
                for conn_idx, conn_pairs in enumerate(pairs_by_conn):
                    if not conn_pairs:
                        continue
                    
                    conn = self.connections[conn_idx]
                    
                    # Добавляем пары в mapping
                    for pair in conn_pairs:
                        ws_symbol = conn.format_symbol_for_ws(pair)
                        conn.symbol_mapping[pair] = ws_symbol
                    
                    # Подписываемся батчами
                    if conn.ws and not conn.ws.closed:
                        try:
                            # Разбиваем на батчи по MAX_SUBSCRIPTIONS_PER_BATCH
                            for batch_start in range(0, len(conn_pairs), config.MAX_SUBSCRIPTIONS_PER_BATCH):
                                batch = conn_pairs[batch_start:batch_start + config.MAX_SUBSCRIPTIONS_PER_BATCH]
                                await conn.subscribe_batch(batch)
                                logger.info(f"[{self.exchange_name}] ✅ Добавлено {len(batch)} пар в соединение #{conn.connection_id}")
                                if batch_start + config.MAX_SUBSCRIPTIONS_PER_BATCH < len(conn_pairs):
                                    await asyncio.sleep(config.BATCH_DELAY)
                        except Exception as e:
                            logger.error(f"[{self.exchange_name}] ❌ Ошибка добавления пар в соединение #{conn.connection_id}: {e}")
                
                self.all_pairs.extend(new_pairs_list)
            
            if pairs_to_remove:
                logger.info(f"[{self.exchange_name}] ➖ Найдено {len(pairs_to_remove)} пар для удаления (вышли за диапазон)")
                # Удаляем пары из списка
                self.all_pairs = [p for p in self.all_pairs if p not in pairs_to_remove]
                # Очищаем историю для удаленных пар
                for conn in self.connections:
                    for pair in pairs_to_remove:
                        if pair in conn.trade_history:
                            del conn.trade_history[pair]
                        if pair in conn.cooldown_end:
                            del conn.cooldown_end[pair]
                        conn.active_subscriptions.discard(pair)
                        if pair in conn.symbol_mapping:
                            del conn.symbol_mapping[pair]
                logger.info(f"[{self.exchange_name}] ✅ Удалено {len(pairs_to_remove)} пар из мониторинга")
            
            if not pairs_to_add and not pairs_to_remove:
                logger.info(f"[{self.exchange_name}] ✅ Список пар актуален, изменений нет")
            
            # Обновляем объемы для всех пар
            for pair in new_pairs:
                if pair in self.pair_volumes:
                    for conn in self.connections:
                        if hasattr(conn, 'pair_volumes'):
                            conn.pair_volumes[pair] = self.pair_volumes[pair]
            
        except Exception as e:
            logger.error(f"[{self.exchange_name}] ❌ Ошибка обновления списка пар: {e}")
            import traceback
            logger.error(traceback.format_exc())
    
    async def auto_update_loop(self):
        """Фоновая задача для периодического обновления списка пар"""
        while self.is_running:
            try:
                await asyncio.sleep(config.AUTO_UPDATE_INTERVAL)
                if self.is_running:
                    await self.update_pairs_list()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"[{self.exchange_name}] ❌ Ошибка в цикле обновления: {e}")
    
    async def wait_for_all_connections_ready(self):
        """Ожидание, пока все соединения завершат подписку"""
        max_wait_time = 300  # Максимальное время ожидания: 5 минут
        check_interval = 2  # Проверяем каждые 2 секунды
        elapsed = 0
        
        # Ждем, пока соединения будут созданы
        while len(self.connections) == 0 and elapsed < 30:
            await asyncio.sleep(0.5)
            elapsed += 0.5
        
        if len(self.connections) == 0:
            return
        
        elapsed = 0  # Сбрасываем счетчик после создания соединений
        
        # Получаем распределение пар для проверки (используем сохраненное, если есть)
        if not hasattr(self, '_distributed_pairs'):
            # Если распределение еще не сохранено, ждем немного
            await asyncio.sleep(2)
            if not hasattr(self, '_distributed_pairs'):
                # Если все еще нет, используем текущее распределение
                distributed_pairs = self.distribute_pairs(self.all_pairs)
            else:
                distributed_pairs = self._distributed_pairs
        else:
            distributed_pairs = self._distributed_pairs
        
        while elapsed < max_wait_time:
            # Проверяем, сколько соединений уже имеют активные подписки
            ready_connections = sum(1 for conn in self.connections if len(conn.active_subscriptions) > 0)
            total_subscriptions = sum(len(conn.active_subscriptions) for conn in self.connections)
            
            # Проверяем, что все соединения готовы и подписаны на свои пары (минимум 90% от распределенных)
            all_ready = True
            total_expected = 0
            total_actual = 0
            
            for i, conn in enumerate(self.connections):
                if i < len(distributed_pairs):
                    expected_pairs = len(distributed_pairs[i])
                    actual_pairs = len(conn.active_subscriptions)
                    total_expected += expected_pairs
                    total_actual += actual_pairs
                    # Соединение готово, если подписано на 90%+ своих пар
                    if actual_pairs < expected_pairs * 0.9:
                        all_ready = False
                        break
                elif len(conn.active_subscriptions) == 0:
                    all_ready = False
                    break
            
            # Логируем прогресс каждые 10 секунд
            if elapsed % 10 == 0 and elapsed > 0:
                percentage = (total_actual * 100 // total_expected) if total_expected > 0 else 0
                logger.info(f"[{self.exchange_name}] ⏳ Прогресс подписки: {total_actual}/{total_expected} пар ({percentage}%)")
            
            # Если все соединения имеют подписки на 90%+ своих пар и прошло достаточно времени (минимум 10 секунд), считаем готовым
            if ready_connections == len(self.connections) and all_ready and elapsed >= 10:
                # Все соединения готовы и подписаны на свои пары
                return
            
            # Fallback: если прошло 2 минуты и подписано хотя бы 80%, считаем готовым с предупреждением
            if elapsed >= 120:  # 2 минуты
                percentage = (total_actual * 100 // total_expected) if total_expected > 0 else 0
                if percentage >= 80:
                    logger.warning(f"[{self.exchange_name}] ⚠️ Частичная готовность после 2 минут: {total_actual}/{total_expected} пар ({percentage}%)")
                    return
                elif percentage >= 70 and elapsed >= 180:  # 3 минуты для 70%
                    logger.warning(f"[{self.exchange_name}] ⚠️ Частичная готовность после 3 минут: {total_actual}/{total_expected} пар ({percentage}%)")
                    return
            
            await asyncio.sleep(check_interval)
            elapsed += check_interval
    
    async def send_ready_notification(self):
        """Отправка уведомления в Telegram о готовности системы"""
        total_subscriptions = sum(len(conn.active_subscriptions) for conn in self.connections)
        total_connections = len(self.connections)
        
        message = (
            f"✅ **{self.exchange_name} ГОТОВ К РАБОТЕ!**\n\n"
            f"📡 **Соединений:** {total_connections}\n"
            f"🎯 **Мониторим пар:** {total_subscriptions}\n"
            f"💰 **Диапазон сделок:** ${config.MIN_TRADE_VALUE:.1f} - ${config.MAX_TRADE_VALUE:.1f}\n"
            f"⏱ **Условие:** {config.TRADES_COUNT} сделки за {config.TIME_WINDOW}с\n"
        )
        
        if config.MIN_DAILY_VOLUME > 0:
            message += f"📊 **Объем:** ${config.MIN_DAILY_VOLUME:,.0f} - ${config.MAX_DAILY_VOLUME:,.0f} USDT\n"
        else:
            message += f"📊 **Макс. объем:** ${config.MAX_DAILY_VOLUME:,.0f} USDT\n"
        
        if config.FILTER_BINANCE_PAIRS:
            message += f"🚫 **Фильтр:** БЕЗ пар с Binance Spot\n"
        
        message += f"\n⏰ {datetime.now().strftime('%H:%M:%S')}"
        
        try:
            async with aiohttp.ClientSession() as session:
                url = f"https://api.telegram.org/bot{config.TELEGRAM_BOT_TOKEN}/sendMessage"
                payload = {
                    'chat_id': config.TELEGRAM_CHAT_ID,
                    'text': message,
                    'parse_mode': 'Markdown'
                }
                async with session.post(url, json=payload) as response:
                    if response.status == 200:
                        logger.info(f"[{self.exchange_name}] 📨 Уведомление о готовности отправлено")
                    else:
                        error_text = await response.text()
                        logger.error(f"Ошибка Telegram: {error_text}")
        except Exception as e:
            logger.error(f"Ошибка отправки уведомления о готовности: {e}")
    
    async def run(self):
        """Запуск всех соединений"""
        logger.info(f"[{self.exchange_name}] Запуск: биржа {self.exchange_name}")
        
        self.all_pairs = await self.get_all_low_volume_pairs()
        
        if not self.all_pairs:
            logger.error(f"[{self.exchange_name}] ❌ Нет пар для мониторинга")
            return
        
        logger.info(f"[{self.exchange_name}] Количество найденных монет: {len(self.all_pairs)}")
        
        # Сохраняем список монет в файл для MEXC, Bybit, Bitget и Gate.io в формате SYMBOLUSDT
        if self.exchange_name in ["MEXC", "Bybit", "Bitget", "Gate.io"] and self.all_pairs:
            try:
                # Определяем имя файла в зависимости от биржи
                filename_map = {
                    "MEXC": "mexc_pairs_list.txt",
                    "Bybit": "bybit_pairs_list.txt",
                    "Bitget": "bitget_pairs_list.txt",
                    "Gate.io": "gate_pairs_list.txt"
                }
                filename = filename_map.get(self.exchange_name)
                
                if filename:
                    # Преобразуем формат из "SYMBOL/USDT" в "SYMBOLUSDT"
                    symbols_list = [pair.replace("/USDT", "USDT") for pair in self.all_pairs]
                    # Получаем текущее время в формате H:M:S
                    current_time = datetime.now().strftime("%H:%M:%S")
                    with open(filename, 'w', encoding='utf-8') as f:
                        # Записываем время перезаписи в первой строке
                        f.write(f"{current_time}\n")
                        f.write('\n'.join(symbols_list))
                    logger.info(f"[{self.exchange_name}] ✅ Список из {len(symbols_list)} монет сохранен в {filename} (время: {current_time})")
            except Exception as e:
                logger.error(f"[{self.exchange_name}] ❌ Ошибка сохранения списка монет: {e}")
        
        if config.FILTER_BINANCE_PAIRS:
            logger.info(f"[{self.exchange_name}] Binance Spot: исключен")
        
        # Получаем количество соединений для этой биржи
        max_connections = self.get_max_connections(len(self.all_pairs))
        
        for i in range(max_connections):
            rate_limiter = RateLimiter(config.SUBSCRIPTIONS_PER_MINUTE)
            conn = self.create_connection(i + 1, rate_limiter, self)
            self.connections.append(conn)
        
        distributed_pairs = self.distribute_pairs(self.all_pairs)
        self._distributed_pairs = distributed_pairs  # Сохраняем для проверки готовности ДО запуска задач
        
        tasks = []
        for i, conn in enumerate(self.connections):
            if i < len(distributed_pairs):
                task = asyncio.create_task(conn.run(distributed_pairs[i]))
                tasks.append(task)
        
        # Даем время на создание соединений перед проверкой готовности
        await asyncio.sleep(0.5)
        
        # Ждем, пока все соединения будут готовы (подписаны на все пары)
        # Это должно произойти ДО того, как соединения начнут обрабатывать сделки
        await self.wait_for_all_connections_ready()
        
        # Собираем все отклоненные пары из всех соединений для fallback механизма
        all_failed_pairs = []
        for conn in self.connections:
            if hasattr(conn, 'failed_pairs') and conn.failed_pairs:
                all_failed_pairs.extend(conn.failed_pairs)
        
        # Убираем дубликаты
        all_failed_pairs = list(set(all_failed_pairs))
        
        # Если есть отклоненные пары, создаем дополнительное соединение для них
        fallback_task = None
        if all_failed_pairs:
            logger.info(f"[{self.exchange_name}] 🔄 Найдено {len(all_failed_pairs)} отклоненных пар, создаем fallback соединение через 30 секунд...")
            fallback_task = asyncio.create_task(self.create_fallback_connection(all_failed_pairs))
        
        await self.send_ready_notification()
        logger.info(f"✅ {self.exchange_name} готов к работе")
        
        # Устанавливаем событие готовности для других частей системы
        self.ready_event.set()
        
        # Запускаем фоновую задачу обновления списка пар
        update_task = None
        if config.AUTO_UPDATE_PAIRS:
            update_task = asyncio.create_task(self.auto_update_loop())
        
        # Теперь все соединения готовы и начинают обрабатывать сделки
        # await asyncio.gather() будет работать бесконечно, обрабатывая сделки
        try:
            gather_tasks = list(tasks)
            if update_task:
                gather_tasks.append(update_task)
            if fallback_task:
                gather_tasks.append(fallback_task)
            await asyncio.gather(*gather_tasks)
        except KeyboardInterrupt:
            logger.info(f"\n[{self.exchange_name}] 🛑 Остановлено пользователем")
            for conn in self.connections:
                conn.is_running = False
            if update_task:
                update_task.cancel()
            if fallback_task:
                fallback_task.cancel()
        except Exception as e:
            logger.error(f"[{self.exchange_name}] Критическая ошибка: {e}")
        
        logger.info(f"[{self.exchange_name}] 👋 Система остановлена")
    
    async def create_fallback_connection(self, failed_pairs: List[str]):
        """Создание дополнительных соединений для отклоненных пар (fallback механизм)"""
        try:
            # Ждем 30 секунд перед созданием fallback соединений
            logger.info(f"[{self.exchange_name}] ⏳ Ожидание 30 секунд перед созданием fallback соединений для {len(failed_pairs)} пар...")
            await asyncio.sleep(30.0)
            
            if not failed_pairs:
                logger.info(f"[{self.exchange_name}] ℹ️ Нет отклоненных пар для fallback соединений")
                return
            
            # Рассчитываем количество fallback соединений (не более 38 пар на соединение)
            max_pairs_per_fallback = 38
            num_fallback_connections = max(1, (len(failed_pairs) + max_pairs_per_fallback - 1) // max_pairs_per_fallback)
            
            logger.info(f"[{self.exchange_name}] 🔄 Создание {num_fallback_connections} fallback соединений для {len(failed_pairs)} отклоненных пар...")
            
            # Распределяем пары равномерно между fallback соединениями
            fallback_tasks = []
            base_connection_id = len(self.connections)
            
            for i in range(num_fallback_connections):
                start_idx = i * len(failed_pairs) // num_fallback_connections
                end_idx = (i + 1) * len(failed_pairs) // num_fallback_connections if i < num_fallback_connections - 1 else len(failed_pairs)
                pairs_for_conn = failed_pairs[start_idx:end_idx]
                
                if not pairs_for_conn:
                    continue
                
                # Создаем новое соединение с уникальным ID
                fallback_connection_id = base_connection_id + i + 1
                rate_limiter = RateLimiter(config.SUBSCRIPTIONS_PER_MINUTE)
                fallback_conn = self.create_connection(fallback_connection_id, rate_limiter, self)
                self.connections.append(fallback_conn)
                
                # Запускаем соединение в фоне
                fallback_task = asyncio.create_task(fallback_conn.run(pairs_for_conn))
                fallback_tasks.append(fallback_task)
                
                logger.info(f"[{self.exchange_name}] ✅ Fallback соединение #{fallback_connection_id} создано для {len(pairs_for_conn)} пар")
            
            # Ждем завершения всех fallback задач (они будут работать бесконечно)
            if fallback_tasks:
                await asyncio.gather(*fallback_tasks)
            
        except Exception as e:
            logger.error(f"[{self.exchange_name}] ❌ Ошибка создания fallback соединений: {e}")
            import traceback
            logger.error(traceback.format_exc())

