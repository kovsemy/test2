import asyncio
import logging
import sys
import os

# Устанавливаем UTF-8 для Windows
if sys.platform == 'win32':
    os.system('chcp 65001 >nul 2>&1')
    sys.stdout.reconfigure(encoding='utf-8') if hasattr(sys.stdout, 'reconfigure') else None

from bybit_monitor import BybitMultiConnectionMonitor
from gate_monitor import GateMultiConnectionMonitor
from mexc_monitor import MexcMultiConnectionMonitor
from bitget_monitor import BitgetMultiConnectionMonitor
import config

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    datefmt='%H:%M:%S'
)
logger = logging.getLogger(__name__)


async def main():
    """Запуск мониторинга для обеих бирж"""
    logger.info("=" * 70)
    logger.info("🚀 МУЛЬТИБИРЖЕВОЙ МОНИТОРИНГ")
    logger.info("=" * 70)
    # Формируем список включенных бирж для отображения
    enabled_list = []
    if config.ENABLED_EXCHANGES.get("Bybit", False):
        enabled_list.append(f"Bybit={config.MAX_CONNECTIONS_BYBIT if config.MAX_CONNECTIONS_BYBIT > 0 else 'авто'}")
    if config.ENABLED_EXCHANGES.get("Gate.io", False):
        enabled_list.append(f"Gate.io={config.MAX_CONNECTIONS_GATE if config.MAX_CONNECTIONS_GATE > 0 else 'авто'}")
    if config.ENABLED_EXCHANGES.get("MEXC", False):
        enabled_list.append(f"MEXC={config.MAX_CONNECTIONS_MEXC if config.MAX_CONNECTIONS_MEXC > 0 else 'авто'}")
    if config.ENABLED_EXCHANGES.get("Bitget", False):
        enabled_list.append(f"Bitget={config.MAX_CONNECTIONS_BITGET if config.MAX_CONNECTIONS_BITGET > 0 else 'авто'}")
    
    logger.info(f"📡 Соединений: {', '.join(enabled_list) if enabled_list else 'нет включенных бирж'}")
    logger.info(f"💰 Диапазон сделок: ${config.MIN_TRADE_VALUE:.1f} - ${config.MAX_TRADE_VALUE:.1f}")
    if config.MIN_DAILY_VOLUME > 0:
        logger.info(f"📊 Диапазон объемов: ${config.MIN_DAILY_VOLUME:,.0f} - ${config.MAX_DAILY_VOLUME:,.0f} USDT")
    else:
        logger.info(f"📊 Макс. объем: ${config.MAX_DAILY_VOLUME:,.0f} USDT")
    logger.info(f"⏱ Условие: {config.TRADES_COUNT} сделки за {config.TIME_WINDOW} секунд")
    logger.info(f"⏳ Кд после сигнала: {config.COOLDOWN_MINUTES} минут")
    
    if config.FILTER_BINANCE_PAIRS:
        logger.info(f"🚫 ФИЛЬТР: Исключаем пары с Binance Spot")
    
    if config.AUTO_UPDATE_PAIRS:
        logger.info(f"🔄 Автообновление списка пар: каждые {config.AUTO_UPDATE_INTERVAL // 60} минут")
    
    logger.info("=" * 70)
    logger.info("🎯 АРХИТЕКТУРА:")
    logger.info(f"  • Отдельные настройки соединений для каждой биржи")
    if config.AUTO_CALCULATE_CONNECTIONS:
        logger.info(f"  • Авто-расчет: ~{config.PAIRS_PER_CONNECTION} пар на соединение")
    logger.info(f"  • Только эксклюзивные монеты (без Binance)")
    logger.info(f"  • Равномерное распределение пар")
    logger.info("=" * 70)
    logger.info("⚠️  Первый запуск займет 5-10 минут на сбор пар")
    logger.info("=" * 70)
    
    # Создаем список мониторов для включенных бирж
    monitors = []
    monitor_tasks = []
    
    # Инициализируем мониторы для включенных бирж
    # Явно проверяем, что значение равно True
    bybit_enabled = config.ENABLED_EXCHANGES.get("Bybit", False) is True
    gate_enabled = config.ENABLED_EXCHANGES.get("Gate.io", False) is True
    mexc_enabled = config.ENABLED_EXCHANGES.get("MEXC", False) is True
    bitget_enabled = config.ENABLED_EXCHANGES.get("Bitget", False) is True
    
    logger.info(f"🔍 Проверка конфигурации бирж:")
    logger.info(f"  • Bybit: {bybit_enabled} (config: {config.ENABLED_EXCHANGES.get('Bybit', 'не найдено')})")
    logger.info(f"  • Gate.io: {gate_enabled} (config: {config.ENABLED_EXCHANGES.get('Gate.io', 'не найдено')})")
    logger.info(f"  • MEXC: {mexc_enabled} (config: {config.ENABLED_EXCHANGES.get('MEXC', 'не найдено')})")
    logger.info(f"  • Bitget: {bitget_enabled} (config: {config.ENABLED_EXCHANGES.get('Bitget', 'не найдено')})")
    
    if bybit_enabled:
        monitors.append(("Bybit", BybitMultiConnectionMonitor()))
    
    if gate_enabled:
        monitors.append(("Gate.io", GateMultiConnectionMonitor()))
    
    if mexc_enabled:
        monitors.append(("MEXC", MexcMultiConnectionMonitor()))
    
    if bitget_enabled:
        monitors.append(("Bitget", BitgetMultiConnectionMonitor()))
    
    if not monitors:
        logger.error("❌ Нет включенных бирж! Проверьте настройки ENABLED_EXCHANGES в config.py")
        return
    
    logger.info(f"📋 Включенные биржи: {', '.join([name for name, _ in monitors])}")
    
    # Запускаем биржи последовательно, но они работают параллельно
    try:
        all_tasks = []
        
        for i, (exchange_name, monitor) in enumerate(monitors):
            logger.info(f"🚀 Запуск {exchange_name}...")
            
            # Создаем задачу для текущей биржи (она запустится в фоне)
            task = asyncio.create_task(monitor.run())
            all_tasks.append(task)
            monitor_tasks.append((exchange_name, monitor, task))
            
            # Если это не последняя биржа, ждем пока она полностью загрузится
            # run() внутри уже ждет готовности и отправляет уведомление перед началом обработки сделок
            # Но нам нужно дождаться этого момента перед запуском следующей биржи
            if i < len(monitors) - 1:
                # Ждем события готовности биржи
                # Задача уже запущена через asyncio.create_task(), поэтому она работает в фоне
                # Событие будет установлено в run() после wait_for_all_connections_ready()
                # После этого run() продолжит работу и начнет обрабатывать сделки через await asyncio.gather()
                await monitor.ready_event.wait()
                logger.info(f"✅ {exchange_name} готов к работе, запускаем следующую биржу...")
        
        # Ждем завершения всех задач (они работают бесконечно и параллельно)
        # Все биржи работают одновременно после того, как каждая загрузилась
        await asyncio.gather(*all_tasks)
        
    except KeyboardInterrupt:
        logger.info("\n🛑 Остановлено пользователем")
        for _, monitor, _ in monitor_tasks:
            monitor.is_running = False
            for conn in monitor.connections:
                conn.is_running = False
    except Exception as e:
        logger.error(f"Критическая ошибка: {e}")
    
    logger.info("👋 Система остановлена")


if __name__ == "__main__":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    
    print("=" * 70)
    enabled_names = [name for name, enabled in config.ENABLED_EXCHANGES.items() if enabled]
    exchange_title = ", ".join(enabled_names) if enabled_names else "нет включенных бирж"
    print(f"🚀 МОНИТОРИНГ: {exchange_title}")
    print("=" * 70)
    # Формируем список включенных бирж для отображения
    enabled_list = []
    if config.ENABLED_EXCHANGES.get("Bybit", False):
        enabled_list.append(f"Bybit={config.MAX_CONNECTIONS_BYBIT if config.MAX_CONNECTIONS_BYBIT > 0 else 'авто'}")
    if config.ENABLED_EXCHANGES.get("Gate.io", False):
        enabled_list.append(f"Gate.io={config.MAX_CONNECTIONS_GATE if config.MAX_CONNECTIONS_GATE > 0 else 'авто'}")
    if config.ENABLED_EXCHANGES.get("MEXC", False):
        enabled_list.append(f"MEXC={config.MAX_CONNECTIONS_MEXC if config.MAX_CONNECTIONS_MEXC > 0 else 'авто'}")
    
    enabled_names = [name for name, enabled in config.ENABLED_EXCHANGES.items() if enabled]
    exchange_title = ", ".join(enabled_names) if enabled_names else "нет включенных бирж"
    
    print(f"📡 Соединений: {', '.join(enabled_list) if enabled_list else 'нет включенных бирж'}")
    print(f"💰 Диапазон сделок: ${config.MIN_TRADE_VALUE:.1f} - ${config.MAX_TRADE_VALUE:.1f}")
    if config.MIN_DAILY_VOLUME > 0:
        print(f"📊 Диапазон объемов: ${config.MIN_DAILY_VOLUME:,.0f} - ${config.MAX_DAILY_VOLUME:,.0f} USDT")
    else:
        print(f"📊 Макс. объем: ${config.MAX_DAILY_VOLUME:,.0f} USDT")
    print(f"⏱ Условие: {config.TRADES_COUNT} сделки за {config.TIME_WINDOW} секунд")
    print(f"⏳ Кд после сигнала: {config.COOLDOWN_MINUTES} минут")
    
    if config.FILTER_BINANCE_PAIRS:
        print(f"🚫 ФИЛЬТР: Исключаем пары с Binance Spot")
    
    if config.AUTO_UPDATE_PAIRS:
        print(f"🔄 Автообновление списка пар: каждые {config.AUTO_UPDATE_INTERVAL // 60} минут")
    
    print("=" * 70)
    print("🎯 АРХИТЕКТУРА:")
    print(f"  • Отдельные настройки соединений для каждой биржи")
    if config.AUTO_CALCULATE_CONNECTIONS:
        print(f"  • Авто-расчет: ~{config.PAIRS_PER_CONNECTION} пар на соединение")
    print(f"  • Только эксклюзивные монеты (без Binance)")
    print(f"  • Равномерное распределение пар")
    print("=" * 70)
    print("⚠️  Первый запуск займет 5-10 минут на сбор пар")
    print("=" * 70)
    
    asyncio.run(main())


