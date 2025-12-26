import asyncio
import aiohttp
import json
import logging
import time
from typing import List, Set, Optional
import ccxt
import struct
import sys
import os

# Добавляем путь к сгенерированным Protobuf классам
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from mexc_pb import PushDataV3ApiWrapper_pb2, PublicAggreDealsV3Api_pb2
from base_exchange import BaseWebSocketConnection, BaseMultiConnectionMonitor, RateLimiter
import config

logger = logging.getLogger(__name__)

# MEXC WebSocket URL для спотовых сделок (V3 API с Protobuf)
# С 4 августа 2025 MEXC перешла на новый URL и Protobuf формат
# Новый URL: wss://wbs-api.mexc.com/ws
MEXC_WS_URL = "wss://wbs-api.mexc.com/ws"


class MexcWebSocketConnection(BaseWebSocketConnection):
    """WebSocket соединение для MEXC"""
    def __init__(self, connection_id: int, rate_limiter: RateLimiter, monitor=None):
        super().__init__(connection_id, rate_limiter, "MEXC", monitor)
    
    def parse_protobuf_trade(self, data: bytes) -> Optional[dict]:
        """Парсинг Protobuf сообщения о сделках от MEXC используя официальные классы"""
        try:
            # Парсим обертку PushDataV3ApiWrapper
            wrapper = PushDataV3ApiWrapper_pb2.PushDataV3ApiWrapper()
            wrapper.ParseFromString(data)
            
            # Проверяем, что это aggregated deals (field 314)
            if not wrapper.HasField('publicAggreDeals'):
                logger.debug(f"[MEXC Conn {self.connection_id}] Сообщение не содержит publicAggreDeals. Channel: {wrapper.channel}")
                return None
            
            # Извлекаем данные aggregated deals
            aggre_deals = wrapper.publicAggreDeals
            
            # Извлекаем символ из wrapper
            symbol = wrapper.symbol if wrapper.HasField('symbol') else None
            
            # Если символа нет, пробуем извлечь из канала
            if not symbol and wrapper.channel:
                # Канал имеет формат: spot@public.aggre.deals.v3.api.pb@10ms@SYMBOL
                channel_parts = wrapper.channel.split('@')
                if len(channel_parts) >= 4:
                    symbol = channel_parts[-1]
            
            if not symbol:
                logger.warning(f"[MEXC Conn {self.connection_id}] Не удалось извлечь символ из сообщения. Channel: {wrapper.channel}")
                return None
            
            # Конвертируем символ в формат с / (например, SOLUSDT -> SOL/USDT)
            if len(symbol) > 4 and symbol.endswith('USDT'):
                symbol_formatted = f"{symbol[:-4]}/USDT"
            else:
                symbol_formatted = symbol
            
            # Парсим сделки
            deals = []
            for deal_item in aggre_deals.deals:
                try:
                    price = float(deal_item.price)
                    quantity = float(deal_item.quantity) if deal_item.quantity else 0.001  # Для aggregated deals quantity может отсутствовать
                    trade_type = deal_item.tradeType  # 1 = buy, 2 = sell
                    deal_time = deal_item.time if deal_item.time else None
                    
                    side = 'buy' if trade_type == 1 else 'sell'
                    
                    deals.append({
                        'price': price,
                        'amount': quantity,
                        'side': side,
                        'timestamp': deal_time
                    })
                    
                    logger.debug(f"[MEXC Conn {self.connection_id}] ✅ Распарсена сделка: price={price}, amount={quantity}, side={side}, time={deal_time}")
                except (ValueError, AttributeError) as e:
                    logger.warning(f"[MEXC Conn {self.connection_id}] ⚠️ Ошибка парсинга сделки: {e}")
                    continue
            
            if deals:
                return {
                    'channel': wrapper.channel,
                    'symbol': symbol_formatted,
                    'timestamp': wrapper.createTime if wrapper.HasField('createTime') else None,
                    'deals': deals
                }
            
            return None
            
        except Exception as e:
            logger.warning(f"[MEXC Conn {self.connection_id}] Ошибка парсинга Protobuf: {e}")
            import traceback
            logger.debug(traceback.format_exc())
            return None
    
    def parse_protobuf_trade_old(self, data: bytes) -> Optional[dict]:
        """Старый метод парсинга (оставлен для справки)"""
        try:
            # Анализ hex-дампов показывает структуру:
            # Поле 1 (tag 0x0a = field 1, wire type 2): канал (string)
            # Поле 3 (tag 0x1a = field 3, wire type 2): символ (string)
            # Поле 6 (tag 0x30 = field 6, wire type 0): timestamp (varint)
            # Поле 26 (tag 0xd2 = field 26, wire type 2): сделки (repeated, вложенные сообщения)
            # ПРИМЕЧАНИЕ: В Protobuf повторяющиеся поля могут идти в любом порядке!
            
            pos = 0
            channel = None
            symbol = None
            timestamp = None
            deals = []
            
            # Проходим по всем полям в сообщении
            while pos < len(data):
                if pos >= len(data):
                    break
                
                # Читаем tag (field number и wire type)
                tag_byte = data[pos]
                pos += 1
                
                if tag_byte == 0:
                    break
                
                field_num = tag_byte >> 3
                wire_type = tag_byte & 0x7
                
                if wire_type == 2:  # String или bytes (вложенное сообщение)
                    # Читаем длину
                    length = 0
                    shift = 0
                    while pos < len(data):
                        byte_val = data[pos]
                        pos += 1
                        length |= (byte_val & 0x7F) << shift
                        if not (byte_val & 0x80):
                            break
                        shift += 7
                    
                    if pos + length > len(data):
                        break
                    
                    value = data[pos:pos+length]
                    pos += length
                    
                    if field_num == 1:  # Канал
                        channel = value.decode('utf-8', errors='ignore')
                    elif field_num == 3:  # Символ
                        symbol = value.decode('utf-8', errors='ignore')
                    elif field_num == 26:  # Поле 26 - сделки (MEXC использует field 26, а не 2!)
                        # Парсим вложенное сообщение со сделкой
                        # Проверяем, что это не канал (канал начинается с "spot@")
                        try:
                            value_str = value.decode('utf-8', errors='ignore')
                            if value_str.startswith('spot@'):
                                # Это канал, а не сделка - пропускаем
                                logger.debug(f"[MEXC Conn {self.connection_id}] Пропускаем канал в поле 26: {value_str}")
                                continue
                        except:
                            pass  # Если не удалось декодировать, продолжаем парсинг
                        
                        # Парсим вложенное сообщение со сделкой
                        # value уже содержит данные сделки (без тега field 26)
                        # Если данные начинаются с field 8 (tag 0x42), это вложенное сообщение
                        # Нужно рекурсивно распарсить его
                        if len(value) > 0 and value[0] == 0x42:
                            # Это вложенное сообщение с field 8
                            # Пропускаем тег field 8 и читаем длину
                            deal_data = value[1:]
                            inner_length = 0
                            shift = 0
                            pos_inner = 0
                            while pos_inner < len(deal_data):
                                byte_val = deal_data[pos_inner]
                                pos_inner += 1
                                inner_length |= (byte_val & 0x7F) << shift
                                if not (byte_val & 0x80):
                                    break
                                shift += 7
                            # Извлекаем данные сделки из вложенного сообщения
                            if pos_inner + inner_length <= len(deal_data):
                                actual_deal_data = deal_data[pos_inner:pos_inner+inner_length]
                            else:
                                # Если данных недостаточно, используем все доступные данные
                                actual_deal_data = deal_data[pos_inner:]
                        else:
                            # Данные уже являются данными сделки (без дополнительного вложения)
                            actual_deal_data = value
                        
                        # Парсим вложенное сообщение со сделкой
                        logger.debug(f"[MEXC Conn {self.connection_id}] Парсим сделку из {len(actual_deal_data)} байт: {actual_deal_data.hex()[:50]}...")
                        deal = self.parse_protobuf_deal(actual_deal_data)
                        if deal:
                            deals.append(deal)
                            logger.debug(f"[MEXC Conn {self.connection_id}] ✅ Распарсена сделка: price={deal.get('price')}, amount={deal.get('amount')}, side={deal.get('side')}")
                        else:
                            # Логируем для отладки, если не удалось распарсить
                            logger.warning(f"[MEXC Conn {self.connection_id}] ⚠️ Не удалось распарсить сделку из {len(actual_deal_data)} байт: {actual_deal_data.hex()[:100]}")
                            logger.warning(f"[MEXC Conn {self.connection_id}] Полные данные сделки: {actual_deal_data.hex()}")
                
                elif wire_type == 0:  # Varint
                    # Читаем varint (timestamp)
                    value = 0
                    shift = 0
                    while pos < len(data):
                        byte_val = data[pos]
                        pos += 1
                        value |= (byte_val & 0x7F) << shift
                        if not (byte_val & 0x80):
                            break
                        shift += 7
                    
                    if field_num == 6:  # Timestamp (MEXC использует field 6)
                        timestamp = value
                
                # Продолжаем парсинг - не break, чтобы обработать все повторяющиеся поля
            
            # Если есть символ, но нет сделок, продолжаем парсинг с текущей позиции
            # Поле 2 (сделки) может идти после timestamp, и может быть несколько полей 2
            if symbol and not deals:
                # Продолжаем парсинг с текущей позиции, чтобы найти все поля 2
                while pos < len(data):
                    if pos >= len(data):
                        break
                    
                    tag_byte = data[pos]
                    pos += 1
                    
                    if tag_byte == 0:
                        break
                    
                    field_num = tag_byte >> 3
                    wire_type = tag_byte & 0x7
                    
                    if wire_type == 2:  # String/bytes - вложенное сообщение
                        length = 0
                        shift = 0
                        while pos < len(data):
                            byte_val = data[pos]
                            pos += 1
                            length |= (byte_val & 0x7F) << shift
                            if not (byte_val & 0x80):
                                break
                            shift += 7
                        
                        if pos + length > len(data):
                            break
                        
                        value = data[pos:pos+length]
                        pos += length
                        
                        if field_num == 26:  # Поле 26 - сделки (MEXC использует field 26)
                            # Проверяем, что это не канал (канал начинается с "spot@")
                            value_str = value.decode('utf-8', errors='ignore')
                            if value_str.startswith('spot@'):
                                # Это канал, а не сделка - пропускаем
                                logger.debug(f"[MEXC Conn {self.connection_id}] Пропускаем канал в поле 2 (второй проход): {value_str}")
                                continue
                            
                            deal = self.parse_protobuf_deal(value)
                            if deal:
                                deals.append(deal)
                            else:
                                # Логируем для отладки, если не удалось распарсить
                                if len(data) < 200:
                                    logger.debug(f"[MEXC Conn {self.connection_id}] ⚠️ Не удалось распарсить сделку из {len(value)} байт: {value.hex()[:50]}")
                    elif wire_type == 0:  # Varint
                        value = 0
                        shift = 0
                        while pos < len(data):
                            byte_val = data[pos]
                            pos += 1
                            value |= (byte_val & 0x7F) << shift
                            if not (byte_val & 0x80):
                                break
                            shift += 7
                        
                        if field_num == 6 and timestamp is None:  # Timestamp (MEXC использует field 6)
                            timestamp = value
                    else:
                        # Неизвестный тип - пропускаем
                        continue
            
            if deals and symbol:
                return {
                    'channel': channel,
                    'symbol': symbol,
                    'timestamp': timestamp,
                    'deals': deals
                }
            elif symbol and not deals:
                # Если есть символ, но нет сделок - логируем для отладки
                # Пробуем найти сделки в оставшихся данных
                if pos < len(data):
                    remaining = data[pos:]
                    logger.warning(f"[MEXC Conn {self.connection_id}] ⚠️ Есть символ {symbol}, но нет сделок. Channel: {channel}, pos={pos}, len={len(data)}")
                    logger.warning(f"[MEXC Conn {self.connection_id}] Оставшиеся данные (hex): {remaining.hex()}")
                    # Пробуем распарсить оставшиеся данные как поле 2
                    remaining_pos = 0
                    while remaining_pos < len(remaining):
                        if remaining_pos >= len(remaining):
                            break
                        
                        tag_byte = remaining[remaining_pos]
                        remaining_pos += 1
                        
                        if tag_byte == 0:
                            break
                        
                        field_num = tag_byte >> 3
                        wire_type = tag_byte & 0x7
                        
                        if wire_type == 2 and field_num == 26:  # Поле 26 - сделки
                            # Читаем длину
                            length = 0
                            shift = 0
                            while remaining_pos < len(remaining):
                                byte_val = remaining[remaining_pos]
                                remaining_pos += 1
                                length |= (byte_val & 0x7F) << shift
                                if not (byte_val & 0x80):
                                    break
                                shift += 7
                            
                            if remaining_pos + length <= len(remaining):
                                deal_data = remaining[remaining_pos:remaining_pos+length]
                                remaining_pos += length
                                
                                # Проверяем, что это не канал
                                try:
                                    deal_str = deal_data.decode('utf-8', errors='ignore')
                                    if not deal_str.startswith('spot@'):
                                        deal = self.parse_protobuf_deal(deal_data)
                                        if deal:
                                            deals.append(deal)
                                except:
                                    deal = self.parse_protobuf_deal(deal_data)
                                    if deal:
                                        deals.append(deal)
                        else:
                            # Пропускаем неизвестные поля
                            if wire_type == 2:
                                length = 0
                                shift = 0
                                while remaining_pos < len(remaining):
                                    byte_val = remaining[remaining_pos]
                                    remaining_pos += 1
                                    length |= (byte_val & 0x7F) << shift
                                    if not (byte_val & 0x80):
                                        break
                                    shift += 7
                                remaining_pos += length
                            elif wire_type == 0:
                                while remaining_pos < len(remaining):
                                    byte_val = remaining[remaining_pos]
                                    remaining_pos += 1
                                    if not (byte_val & 0x80):
                                        break
                            else:
                                break
                    
                    if deals:
                        return {
                            'channel': channel,
                            'symbol': symbol,
                            'timestamp': timestamp,
                            'deals': deals
                        }
            
            return None
            
        except Exception as e:
            logger.debug(f"[MEXC Conn {self.connection_id}] Ошибка парсинга Protobuf: {e}")
            return None
    
    def parse_protobuf_deal(self, data: bytes) -> Optional[dict]:
        """Парсинг одной сделки из Protobuf
        
        Структура сделки (из hex-дампов и официального примера):
        - Поле 1 (tag 0x0a = field 1, wire type 2): цена (string)
        - Поле 2 (tag 0x12 = field 2, wire type 2): количество (string) - может отсутствовать в aggregated deals
        - Поле 3 (tag 0x18 = field 3, wire type 0): сторона (varint, 1=buy, 2=sell)
        - Поле 4 (tag 0x20 = field 4, wire type 0): timestamp (varint) - может отсутствовать
        
        ВАЖНО: В Protobuf поля могут идти в любом порядке!
        """
        try:
            pos = 0
            price_str = None
            amount_str = None
            side = None
            deal_timestamp = None
            
            # Проходим по всем полям в сообщении
            while pos < len(data):
                if pos >= len(data):
                    break
                
                tag_byte = data[pos]
                pos += 1
                
                if tag_byte == 0:
                    break
                
                field_num = tag_byte >> 3
                wire_type = tag_byte & 0x7
                
                if wire_type == 2:  # String или bytes (length-delimited)
                    # Читаем длину (varint)
                    length = 0
                    shift = 0
                    while pos < len(data):
                        byte_val = data[pos]
                        pos += 1
                        length |= (byte_val & 0x7F) << shift
                        if not (byte_val & 0x80):
                            break
                        shift += 7
                    
                    if pos + length > len(data):
                        break
                    
                    value_bytes = data[pos:pos+length]
                    pos += length
                    
                    # Пробуем декодировать как строку
                    try:
                        value = value_bytes.decode('utf-8', errors='ignore')
                        if field_num == 1:  # Price
                            price_str = value
                        elif field_num == 2:  # Amount
                            amount_str = value
                    except:
                        pass
                
                elif wire_type == 0:  # Varint
                    # Читаем varint
                    value = 0
                    shift = 0
                    while pos < len(data):
                        byte_val = data[pos]
                        pos += 1
                        value |= (byte_val & 0x7F) << shift
                        if not (byte_val & 0x80):
                            break
                        shift += 7
                    
                    if field_num == 3:  # Side (1 = buy, 2 = sell)
                        side = 'buy' if value == 1 else 'sell'
                    elif field_num == 4:  # Timestamp сделки
                        deal_timestamp = value
            
            # Для aggregated deals может не быть amount, используем минимальное значение
            if price_str:
                try:
                    price = float(price_str)
                    if price > 0:
                        # Если amount не указан, используем минимальное значение для aggregated deals
                        # В aggregated deals amount может отсутствовать, используем минимальное значение
                        amount = float(amount_str) if amount_str else 0.001
                        if amount > 0:
                            return {
                                'price': price,
                                'amount': amount,
                                'side': side or 'buy',
                                'timestamp': deal_timestamp
                            }
                except (ValueError, TypeError) as e:
                    pass
            
            return None
            
        except Exception as e:
            logger.debug(f"[MEXC Conn {self.connection_id}] Ошибка парсинга сделки: {e}")
            import traceback
            logger.debug(traceback.format_exc())
            return None
    
    def format_symbol_for_ws(self, symbol: str) -> str:
        # MEXC использует формат AIXUSDT (без слеша)
        return symbol.replace('/', '')
    
    def format_symbol_for_display(self, symbol: str) -> str:
        return symbol.replace('/', '')
    
    async def connect(self) -> bool:
        """Подключение к WebSocket"""
        try:
            logger.info(f"[MEXC Conn {self.connection_id}] 🔗 Подключаюсь...")
            
            self.session = aiohttp.ClientSession()
            self.ws = await self.session.ws_connect(
                MEXC_WS_URL,
                heartbeat=30,
                autoping=True
            )
            
            logger.info(f"[MEXC Conn {self.connection_id}] ✅ Подключено")
            return True
            
        except Exception as e:
            logger.error(f"[MEXC Conn {self.connection_id}] ❌ Ошибка: {e}")
            return False
    
    async def subscribe_batch(self, symbols_batch: List[str]) -> bool:
        """Подписка на батч пар для MEXC"""
        if not symbols_batch:
            return False
        
        await self.rate_limiter.wait_if_needed()
        
        # MEXC V3 API формат подписки согласно официальной документации:
        # https://www.mexc.com/api-docs/spot-v3/websocket-market-streams
        # Официальный пример: https://github.com/mexcdevelop/mexc-api-demo/blob/main/python/websocket/mexc_websocket_proto.py
        # Формат: spot@public.aggre.deals.v3.api.pb@10ms@SYMBOL (обратите внимание на @10ms@, не @100ms@)
        # Фильтруем пары, которые существуют на бирже
        valid_symbols = []
        if self.monitor and hasattr(self.monitor, 'available_markets'):
            for symbol in symbols_batch:
                if symbol in self.monitor.available_markets:
                    market = self.monitor.available_markets[symbol]
                    # Проверяем, что пара активна
                    if market.get('active', True):
                        valid_symbols.append(symbol)
                    else:
                        logger.debug(f"[MEXC Conn {self.connection_id}] ⚠️ {symbol}: пара неактивна, пропускаем")
                else:
                    logger.warning(f"[MEXC Conn {self.connection_id}] ⚠️ {symbol}: пара не найдена на бирже, пропускаем")
        else:
            # Если нет доступа к markets, используем все пары (fallback)
            valid_symbols = symbols_batch
        
        if not valid_symbols:
            logger.warning(f"[MEXC Conn {self.connection_id}] ⚠️ Нет валидных пар для подписки из {len(symbols_batch)} переданных")
            return False
        
        subscriptions = []
        for symbol in valid_symbols:
            ws_symbol = self.format_symbol_for_ws(symbol).upper()  # Верхний регистр обязателен
            # Используем формат с aggre.deals и @10ms@ (как в официальном примере)
            subscriptions.append({
                "method": "SUBSCRIPTION",
                "params": [
                    f"spot@public.aggre.deals.v3.api.pb@10ms@{ws_symbol}"
                ]
            })
        
        try:
            if not self.ws or self.ws.closed:
                logger.error(f"[MEXC Conn {self.connection_id}] ❌ WebSocket закрыт")
                return False
            
            # MEXC позволяет отправлять несколько подписок в одном сообщении
            # Но для надежности отправляем по одной с небольшой задержкой
            confirmed = 0
            failed_pairs = []  # Список пар, которые не удалось подписать
            delay = 1.0  # Начальная задержка между подписками (увеличена до 1 секунды)
            consecutive_failures = 0  # Счетчик последовательных неудач для rate limiting
            
            total = len(valid_symbols)
            logger.info(f"[MEXC Conn {self.connection_id}] 📡 Начинаем подписку на {total} пар...")
            
            for i, sub_msg in enumerate(subscriptions):
                symbol = valid_symbols[i]  # Используем валидную пару
                current = i + 1
                remaining = total - current
                
                await self.ws.send_json(sub_msg)
                
                # Ждем подтверждение подписки
                success = False
                try:
                    response = await asyncio.wait_for(self.ws.receive(), timeout=5.0)
                    
                    if response.type == aiohttp.WSMsgType.TEXT:
                        data = json.loads(response.data)
                        
                        # MEXC V3 может возвращать разные форматы ответов
                        # Проверяем успешную подписку - важно проверить, что msg содержит "success" (не "Not Subscribed")
                        msg = data.get('msg', '').upper()
                        
                        # Проверяем, что это НЕ ошибка подписки
                        if 'NOT SUBSCRIBED' in msg or 'BLOCKED' in msg or 'ERROR' in msg or 'FAILED' in msg:
                            # Сохраняем пару для повторной попытки (только если она валидна)
                            failed_pairs.append(symbol)
                            consecutive_failures += 1
                            
                            # Пробуем альтернативный формат подписки для этой пары
                            alt_sub_msg = {
                                "method": "SUBSCRIPTION",
                                "params": [
                                    f"spot@public.deals.v3.api.pb@{self.format_symbol_for_ws(symbol).upper()}"
                                ]
                            }
                            await self.ws.send_json(alt_sub_msg)
                            # Ждем ответ
                            try:
                                alt_response = await asyncio.wait_for(self.ws.receive(), timeout=3.0)
                                if alt_response.type == aiohttp.WSMsgType.TEXT:
                                    alt_data = json.loads(alt_response.data)
                                    alt_msg = alt_data.get('msg', '').upper()
                                    # Проверяем, что метод не поддерживается или есть ошибка
                                    if not ('NOT SUPPORTED' in alt_msg or 'NOT SUBSCRIBED' in alt_msg or 'BLOCKED' in alt_msg or 'ERROR' in alt_msg or 'FAILED' in alt_msg):
                                        if alt_data.get('code') == 0 and ('SUCCESS' in alt_msg or alt_msg == ''):
                                            # Альтернативная подписка успешна
                                            confirmed += 1
                                            success = True
                                            consecutive_failures = 0  # Сбрасываем счетчик
                                            failed_pairs.remove(symbol)  # Убираем из списка неудачных
                                            logger.info(f"[MEXC Conn {self.connection_id}] ✅ [{current}/{total}] {symbol} (осталось: {remaining})")
                            except asyncio.TimeoutError:
                                pass  # Таймаут - пара остается в failed_pairs
                            
                            if not success:
                                logger.warning(f"[MEXC Conn {self.connection_id}] ❌ [{current}/{total}] {symbol} отклонена (осталось: {remaining})")
                            
                        elif data.get('code') == 0:
                            # MEXC возвращает code: 0 и канал подписки в msg - это успех!
                            # Если msg содержит канал подписки (spot@...) или пустое, это успех
                            if 'SUCCESS' in msg or msg == '' or 'PONG' in msg or 'spot@' in msg.lower():
                                confirmed += 1
                                success = True
                                consecutive_failures = 0  # Сбрасываем счетчик
                                logger.info(f"[MEXC Conn {self.connection_id}] ✅ [{current}/{total}] {symbol} (осталось: {remaining})")
                        # Также проверяем, может быть это уже данные о сделках (значит подписка успешна)
                        elif 'c' in data and 'd' in data:
                            # Это данные о сделках - подписка успешна!
                            confirmed += 1
                            success = True
                            consecutive_failures = 0  # Сбрасываем счетчик
                            logger.info(f"[MEXC Conn {self.connection_id}] ✅ [{current}/{total}] {symbol} (осталось: {remaining})")
                        elif data.get('code') != 0:
                            # Ошибка - добавляем в список неудачных
                            failed_pairs.append(symbol)
                            consecutive_failures += 1
                            logger.warning(f"[MEXC Conn {self.connection_id}] ❌ [{current}/{total}] {symbol} ошибка (осталось: {remaining})")
                            
                    elif response.type == aiohttp.WSMsgType.CLOSED:
                        logger.error(f"[MEXC Conn {self.connection_id}] ❌ Соединение закрыто во время подписки")
                        return False
                        
                except asyncio.TimeoutError:
                    # Если нет ответа, считаем что подписка прошла (MEXC может не отправлять подтверждение)
                    confirmed += 1
                    success = True
                    consecutive_failures = 0  # Сбрасываем счетчик
                    logger.info(f"[MEXC Conn {self.connection_id}] ✅ [{current}/{total}] {symbol} (таймаут, считаем успешной, осталось: {remaining})")
                
                # Адаптивный rate limiter: увеличиваем задержку при последовательных неудачах
                if consecutive_failures >= 3:
                    # Если 3+ последовательных неудачи, увеличиваем задержку экспоненциально
                    delay = min(delay * 2, 5.0)  # Максимум 5 секунд
                    logger.warning(f"[MEXC Conn {self.connection_id}] ⚠️ Rate limiter: {consecutive_failures} неудач подряд, задержка увеличена до {delay:.1f}с")
                elif consecutive_failures == 0 and delay > 1.0:
                    # Если успешные подписки, постепенно уменьшаем задержку
                    delay = max(delay * 0.9, 1.0)  # Минимум 1 секунда
                
                await asyncio.sleep(delay)
                
                # Пауза 2 секунды после каждых 10 подписок
                if current % 10 == 0 and remaining > 0:
                    logger.info(f"[MEXC Conn {self.connection_id}] ⏸️ Пауза 2 секунды после {current} подписок...")
                    await asyncio.sleep(2.0)
            
            # Итоговое логирование батча
            logger.info(f"[MEXC Conn {self.connection_id}] 📊 Батч завершен: {confirmed}/{total} успешно" + (f", {len(failed_pairs)} отклонено" if failed_pairs else ""))
            
            # Сохраняем отклоненные пары для fallback механизма
            if failed_pairs:
                self.failed_pairs.extend(failed_pairs)
            
            if confirmed > 0:
                self.active_subscriptions.update([s for s in valid_symbols if s not in failed_pairs])
                return True
            else:
                logger.error(f"[MEXC Conn {self.connection_id}] ❌ Не получено подтверждений подписки")
                return False
                
        except Exception as e:
            logger.error(f"[MEXC Conn {self.connection_id}] ❌ Ошибка подписки: {e}")
            import traceback
            logger.error(traceback.format_exc())
            return False
    
    async def process_trade_message(self, msg_data: dict):
        """Обработка сообщения о сделке от MEXC"""
        try:
            # MEXC формат сделок может быть разным:
            # 1. {"c": "spot@public.deals.v3.api@AIXUSDT", "d": {"deals": [...]}}
            # 2. {"c": "spot@public.deals.v3.api@AIXUSDT", "d": {"p": "0.123", "v": "100", ...}}
            # 3. {"method": "pong"} - ping/pong
            # 4. {"code": 0, "msg": "success"} - ответ на подписку
            
            # Игнорируем ping/pong
            if msg_data.get('method') == 'pong' or msg_data.get('msg') == 'PONG':
                return
            
                # Игнорируем ответы на подписку
            if 'code' in msg_data and 'msg' in msg_data and msg_data.get('code') == 0:
                msg_text = msg_data.get('msg', '')
                if msg_text.upper() in ['SUCCESS', 'PONG']:
                    return
                # Если это не SUCCESS/PONG, возможно это данные о сделках в другом формате
                # Логируем только если это не стандартное сообщение об ошибке подписки
                if 'NOT SUBSCRIBED' not in msg_text.upper() and 'BLOCKED' not in msg_text.upper():
                    logger.debug(f"[MEXC Conn {self.connection_id}] 📥 Сообщение с code=0: {msg_text[:100]}")
            
            # Проверяем наличие канала
            channel = msg_data.get('c', '')
            if not channel:
                # Логируем неизвестные сообщения для отладки
                logger.debug(f"[MEXC Conn {self.connection_id}] ⚠️ Сообщение без канала: {json.dumps(msg_data)}")
                return
            
            if 'deals' not in channel.lower():
                # Возможно, это другой тип сообщения
                logger.debug(f"[MEXC Conn {self.connection_id}] ⚠️ Канал не содержит 'deals': {channel}")
                return
            
            # Извлекаем символ из канала (spot@public.deals.v3.api@AIXUSDT -> AIXUSDT)
            if '@' in channel:
                parts = channel.split('@')
                if len(parts) >= 3:
                    ws_symbol = parts[-1]  # Последняя часть после последнего @
                else:
                    logger.debug(f"[MEXC Conn {self.connection_id}] ⚠️ Неожиданный формат канала: {channel}")
                    return
            else:
                logger.debug(f"[MEXC Conn {self.connection_id}] ⚠️ Канал без @: {channel}")
                return
            
            # Находим оригинальный символ
            symbol = None
            for rest_symbol, ws_sym in self.symbol_mapping.items():
                if ws_sym == ws_symbol:
                    symbol = rest_symbol
                    break
            
            if not symbol:
                logger.debug(f"[MEXC Conn {self.connection_id}] ⚠️ Символ {ws_symbol} не найден в mapping")
                return
            
            # Обрабатываем данные о сделках
            data = msg_data.get('d', {})
            
            # MEXC может отправлять одну сделку или массив сделок
            deals = []
            if isinstance(data, list):
                deals = data
            elif isinstance(data, dict):
                # Проверяем, есть ли массив deals
                if 'deals' in data and isinstance(data['deals'], list):
                    deals = data['deals']
                # Или это одна сделка
                elif 'p' in data and 'v' in data:
                    deals = [data]
            
            if not deals:
                logger.warning(f"[MEXC Conn {self.connection_id}] ⚠️ Нет данных о сделках в сообщении. Канал: {channel}, Данные: {json.dumps(data)}")
                return
            
            # Обрабатываем каждую сделку
            for deal in deals:
                try:
                    # MEXC формат: {"p": "0.123", "v": "100", "S": 1, "t": 1234567890}
                    # или {"p": "0.123", "v": "100", "S": 1, "T": 1234567890}
                    # S: 1 = buy, 2 = sell
                    # t или T: timestamp в миллисекундах
                    price = float(deal.get('p', 0))
                    amount = float(deal.get('v', 0))
                    side_code = deal.get('S', 1)
                    side = 'buy' if side_code == 1 else 'sell'
                    
                    # Пробуем разные варианты timestamp
                    timestamp = deal.get('t') or deal.get('T') or deal.get('time')
                    if timestamp:
                        timestamp = int(timestamp)
                    else:
                        timestamp = int(time.time() * 1000)
                    
                    if price <= 0 or amount <= 0:
                        continue
                    
                    trade = {
                        'timestamp': timestamp,
                        'price': price,
                        'amount': amount,
                        'side': side,
                    }
                    
                    trade_value = trade['price'] * trade['amount']
                    trade['usdt_value'] = trade_value
                    
                    await self.process_trade(symbol, trade)
                except (ValueError, KeyError) as e:
                    logger.debug(f"[MEXC Conn {self.connection_id}] ⚠️ Ошибка обработки сделки: {e}, данные: {deal}")
                    continue
            
        except Exception as e:
            logger.error(f"[MEXC Conn {self.connection_id}] ❌ Ошибка обработки сообщения: {e}")
            logger.error(f"[MEXC Conn {self.connection_id}] Данные: {json.dumps(msg_data, indent=2)}")
            import traceback
            logger.error(traceback.format_exc())
    
    async def send_ping(self):
        """Отправка ping для MEXC"""
        while self.is_running:
            try:
                if self.ws and not self.ws.closed:
                    # MEXC использует ping в формате {"method": "ping"}
                    ping_msg = {"method": "ping"}
                    await self.ws.send_json(ping_msg)
                    logger.debug(f"[MEXC Conn {self.connection_id}] 📤 Ping отправлен")
                await asyncio.sleep(config.PING_INTERVAL)
            except Exception as e:
                logger.error(f"[MEXC Conn {self.connection_id}] Ошибка ping: {e}")
                break
    
    async def listen(self):
        """Прослушивание сообщений"""
        message_count = 0
        last_log_time = time.time()
        
        try:
            async for msg in self.ws:
                if not self.is_running:
                    break
                
                message_count += 1
                
                # Логируем тип каждого сообщения для отладки
                if msg.type == aiohttp.WSMsgType.TEXT:
                    try:
                        data = json.loads(msg.data)
                        
                        # Обрабатываем ping/pong
                        if data.get('method') == 'pong' or data.get('msg') == 'PONG':
                            continue
                        
                        await self.process_trade_message(data)
                    except json.JSONDecodeError as e:
                        logger.error(f"[MEXC Conn {self.connection_id}] ❌ Ошибка парсинга JSON: {e}, данные: {msg.data}")
                
                elif msg.type == aiohttp.WSMsgType.BINARY:
                    # MEXC отправляет данные в Protobuf формате (бинарные)
                    # Парсим Protobuf сообщение
                    trade_data = self.parse_protobuf_trade(msg.data)
                    
                    if trade_data and trade_data.get('deals'):
                        symbol = trade_data.get('symbol')
                        if symbol:
                            # symbol уже в формате "SOL/USDT" (с слешем)
                            # Проверяем, есть ли он в mapping как ключ
                            if symbol in self.symbol_mapping:
                                original_symbol = symbol
                            else:
                                # Если не найден, пробуем найти по значению (для обратной совместимости)
                                original_symbol = None
                                for rest_symbol, ws_sym in self.symbol_mapping.items():
                                    if ws_sym == symbol:
                                        original_symbol = rest_symbol
                                        break
                            
                            if original_symbol:
                                # Обрабатываем каждую сделку
                                for deal in trade_data['deals']:
                                    timestamp = trade_data.get('timestamp') or int(time.time() * 1000)
                                    trade = {
                                        'timestamp': timestamp,
                                        'price': deal['price'],
                                        'amount': deal['amount'],
                                        'side': deal.get('side', 'buy'),
                                    }
                                    trade_value = trade['price'] * trade['amount']
                                    trade['usdt_value'] = trade_value
                                    
                                    await self.process_trade(original_symbol, trade)
                            else:
                                # Логируем только первые 5 раз
                                if message_count <= 5:
                                    logger.warning(f"[MEXC Conn {self.connection_id}] ⚠️ Символ {symbol} не найден в mapping")
                    
                    # Логирование статистики каждые 5 минут
                    current_time = time.time()
                    if current_time - last_log_time > 300:
                        active_pairs = len(self.trade_history)
                        logger.info(f"[MEXC Conn {self.connection_id}] 📊 Статистика: {message_count} сообщений, {active_pairs} активных пар")
                        last_log_time = current_time
                
                elif msg.type == aiohttp.WSMsgType.CLOSED:
                    logger.warning(f"[MEXC Conn {self.connection_id}] 🔌 Соединение закрыто")
                    break
                elif msg.type == aiohttp.WSMsgType.ERROR:
                    logger.error(f"[MEXC Conn {self.connection_id}] ❌ Ошибка WebSocket: {msg}")
                    break
                else:
                    # Логируем все остальные типы сообщений
                    if message_count <= 20:
                        logger.warning(f"[MEXC Conn {self.connection_id}] ⚠️ Неизвестный тип сообщения: {msg.type}, данные: {msg.data[:100] if hasattr(msg, 'data') and msg.data else 'N/A'}")
                    
        except Exception as e:
            logger.error(f"[MEXC Conn {self.connection_id}] Ошибка чтения: {e}")
            import traceback
            logger.error(traceback.format_exc())


class MexcMultiConnectionMonitor(BaseMultiConnectionMonitor):
    """Менеджер нескольких соединений для MEXC"""
    
    def __init__(self):
        super().__init__("MEXC")
        self.available_markets = {}  # Кэш доступных пар на бирже
    
    async def get_all_low_volume_pairs(self) -> List[str]:
        """Получение всех пар с низким объемом для MEXC"""
        try:
            # Логируем черный список
            blacklist = getattr(config, 'BLACKLIST_MEXC', [])
            if blacklist:
                logger.info(f"[MEXC] 🚫 Черный список: {', '.join(blacklist)}")
            else:
                logger.info(f"[MEXC] 🚫 Черный список: пуст")
            
            logger.info(f"[MEXC] 🔍 Получаем пары с объемом <{config.MAX_DAILY_VOLUME/1_000_000:.0f}M USDT...")
            
            exchange = ccxt.mexc({
                'enableRateLimit': True,
                'options': {
                    'defaultType': 'spot',
                }
            })
            
            # Получаем все спотовые пары
            markets = await asyncio.to_thread(exchange.load_markets)
            
            # Сохраняем markets для проверки существования пар при подписке
            self.available_markets = markets
            
            # Фильтруем только USDT пары
            usdt_pairs = [symbol for symbol in markets.keys() if symbol.endswith('/USDT')]
            logger.info(f"[MEXC] Всего USDT пар: {len(usdt_pairs)}")
            
            # Получаем пары с Binance Spot для исключения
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
            
            # Фильтруем пары по объему и исключаем Binance
            filtered_pairs = []
            checked = 0
            
            for symbol in usdt_pairs:
                if symbol not in markets:
                    continue
                
                checked += 1
                if checked % 100 == 0:
                    logger.info(f"[MEXC] Проверено {checked} пар, найдено {len(filtered_pairs)} подходящих...")
                
                market = markets[symbol]
                
                # Проверяем, что пара активна
                if not market.get('active', True):
                    continue
                
                # Исключаем пары с Binance Spot (кроме исключений)
                if config.FILTER_BINANCE_PAIRS and symbol in binance_pairs:
                    if symbol not in getattr(config, 'BINANCE_FILTER_EXCEPTIONS', []):
                        continue
                
                # Исключаем пары из черного списка
                blacklist = getattr(config, 'BLACKLIST_MEXC', [])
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
                    logger.debug(f"[MEXC] Ошибка получения тикера для {symbol}: {e}")
                    continue
            
            logger.info(f"[MEXC] Количество найденных монет: {len(filtered_pairs)} (проверено {checked} пар)")
            
            if config.FILTER_BINANCE_PAIRS:
                logger.info(f"[MEXC] Binance Spot: исключен")
            
            return filtered_pairs
            
        except Exception as e:
            logger.error(f"[MEXC] ❌ Ошибка получения пар: {e}")
            import traceback
            logger.error(traceback.format_exc())
            return []
    
    async def create_fallback_connection(self, failed_pairs: List[str]):
        """Создание дополнительных соединений для отклоненных пар с проверкой существования"""
        # Фильтруем пары, которые существуют на бирже
        valid_failed_pairs = []
        for pair in failed_pairs:
            if pair in self.available_markets:
                market = self.available_markets[pair]
                if market.get('active', True):
                    valid_failed_pairs.append(pair)
                else:
                    logger.debug(f"[MEXC] ⚠️ {pair}: пара неактивна, исключаем из fallback")
            else:
                logger.warning(f"[MEXC] ⚠️ {pair}: пара не найдена на бирже, исключаем из fallback")
        
        if len(valid_failed_pairs) < len(failed_pairs):
            logger.info(f"[MEXC] 🔍 Отфильтровано {len(failed_pairs) - len(valid_failed_pairs)} несуществующих пар из fallback")
        
        # Вызываем базовый метод с отфильтрованными парами
        await super().create_fallback_connection(valid_failed_pairs)
    
    def create_connection(self, connection_id: int, rate_limiter: RateLimiter, monitor):
        """Создание соединения для MEXC"""
        return MexcWebSocketConnection(connection_id, rate_limiter, monitor)
    
    def get_max_connections(self, pairs_count: int = 0) -> int:
        """Получение максимального количества соединений для MEXC"""
        # Если указано явное количество соединений в конфиге, используем его
        if config.MAX_CONNECTIONS_MEXC > 0:
            return config.MAX_CONNECTIONS_MEXC
        
        if config.AUTO_CALCULATE_CONNECTIONS and pairs_count > 0:
            # MEXC: реальный лимит ~50-60 подписок на соединение (не 100-200!)
            # Используем 40 для максимальной безопасности
            mexc_pairs_per_conn = 40
            # Рассчитываем необходимое количество соединений (округление вверх)
            calculated = max(1, (pairs_count + mexc_pairs_per_conn - 1) // mexc_pairs_per_conn)
            return calculated
        
        return config.MAX_CONNECTIONS if config.MAX_CONNECTIONS > 0 else 1

