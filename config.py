# ========== НАСТРОЙКИ ==========
TELEGRAM_BOT_TOKEN = "8278141606:AAFO_T3xIls0jxFQfbDfUaBJhpCLWlHLA0o"
TELEGRAM_CHAT_ID = "457391233"

# Критерии анализа
TIME_WINDOW = 10
TRADES_COUNT = 15
MAX_TRADE_VALUE = 102.5
MIN_TRADE_VALUE = 0.5
MAX_DAILY_VOLUME = 10_000_000  # Максимальный суточный объем для мониторинга
MIN_DAILY_VOLUME = 0  # Минимальный суточный объем для мониторинга (0 = без ограничения)
COOLDOWN_MINUTES = 30
VALUE_PRECISION = 1  # Округление до 1 знака (3.08 и 3.10 будут в одной группе 3.1)
MIN_PATTERN_DURATION = 0.6  # Минимальное время выполнения паттерна в секундах (для фильтрации ботовых сделок)
MIN_TRADE_INTERVAL = 0.1  # Минимальное время между соседними сделками в секундах (физический лимит для человеческих кликов)

# Настройки WebSocket
# Количество соединений для каждой биржи (0 = автоматический расчет на основе количества пар)
MAX_CONNECTIONS_BYBIT = 3  # Количество соединений для Bybit (0 = авто)
MAX_CONNECTIONS_GATE = 0   # Количество соединений для Gate.io (0 = авто-расчет на основе количества пар)
MAX_CONNECTIONS_MEXC = 0   # Количество соединений для MEXC (0 = авто-расчет на основе количества пар)
MAX_CONNECTIONS_BITGET = 0  # Количество соединений для Bitget (0 = авто-расчет)
MAX_CONNECTIONS = 3  # Устаревшая настройка (используется только если биржевые настройки = 0)

# Автоматический расчет соединений (если MAX_CONNECTIONS_* = 0)
AUTO_CALCULATE_CONNECTIONS = True  # Автоматически рассчитывать количество соединений
PAIRS_PER_CONNECTION = 200  # Примерно сколько пар на одно соединение (для авто-расчета)

MAX_SUBSCRIPTIONS_PER_BATCH = 10  # Возвращено к исходному значению
BATCH_DELAY = 2.0  # Возвращено к исходному значению
SUBSCRIPTIONS_PER_MINUTE = 30  # Возвращено к исходному значению
PING_INTERVAL = 15
RECONNECT_DELAY = 10

# ФИЛЬТРАЦИЯ
TEST_MODE = False  # Тестовый режим: мониторинг только указанных пар для Gate.io
MAX_PAIRS_TO_MONITOR = 0  # 0 = без ограничения (мониторить все подходящие пары)
FILTER_BINANCE_PAIRS = True  # Исключать пары, которые есть на Binance Spot
# Пары из этого списка НЕ будут исключены даже если они есть на Binance Spot
BINANCE_FILTER_EXCEPTIONS = ["FIRO/USDT", "BSV/USDT"]

# ЧЕРНЫЕ СПИСКИ (монеты в этих списках не будут мониториться на соответствующих биржах)
# Формат: ["SYMBOL/USDT", "SYMBOL2/USDT"]
BLACKLIST_MEXC = ["BOSON/USDT", "USELESS/USDT", "BOS/USDT", "OMI/USDT", "AIX/USDT", "SHX/USDT", "APR/USDT", "MEA/USDT", "AVGOON/USDT", "ELIZAOS/USDT", "CTC/USDT", "HVLO/USDT", "GAME/USDT", "ICNT/USDT", "CHECK/USDT", "AIXDROP/USDT", "BCCOIN/USDT", "DST/USDT", "NIGHT/USDT", "PROSFINANCE/USDT", "SINCITYTOKEN/USDT", "XU3O8/USDT", "LIGHT/USDT", "US/USDT"]  # Черный список для MEXC
BLACKLIST_BYBIT = ["ELX/USDT", "AVL/USDT"]  # Черный список для Bybit
BLACKLIST_BITGET = ["VELO/USDT", "UXLINK/USDT", "NS/USDT", "FRAX/USDT", "JELLYJELLY/USDT", "FON/USDT", "HYPE/USDT", "PTB/USDT", "RTX/USDT", "MAPO/USDT"]  # Черный список для Bitget
BLACKLIST_GATE = ["XU3O8/USDT"]  # Черный список для Gate.io

# АВТОМАТИЧЕСКОЕ ОБНОВЛЕНИЕ СПИСКА ПАР
AUTO_UPDATE_PAIRS = True  # Автоматически обновлять список пар (добавлять новые, удалять вышедшие за диапазон)w
AUTO_UPDATE_INTERVAL = 3600  # Интервал обновления в секундах (3600 = 1 час)

# ВКЛЮЧЕНИЕ/ВЫКЛЮЧЕНИЕ БИРЖ
# Установите True для включения биржи, False для выключения
ENABLED_EXCHANGES = {
    "Bybit": True,
    "Gate.io": False,
    "MEXC": True,  # Включено для тестирования SOL/USDT
    "Bitget": True,
    # Добавьте здесь новые биржи по мере реализации
}
# ===============================

