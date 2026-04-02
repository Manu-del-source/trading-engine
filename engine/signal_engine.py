"""
Signal Engine - Core trading logic
Handles WebSocket connection, candle aggregation, and strategy execution
"""

import asyncio
import json
import time
import logging
from collections import defaultdict, deque
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Callable
import websockets

logger = logging.getLogger(__name__)


# ─── DATA STRUCTURES ──────────────────────────────────────────────────────────

@dataclass
class Tick:
    symbol: str
    price: float
    timestamp: float


@dataclass
class Candle:
    symbol: str
    timeframe: int
    open: float
    high: float
    low: float
    close: float
    timestamp: float
    closed: bool = False

    @property
    def body(self):
        return abs(self.close - self.open)

    @property
    def upper_wick(self):
        return self.high - max(self.open, self.close)

    @property
    def lower_wick(self):
        return min(self.open, self.close) - self.low

    @property
    def is_bullish(self):
        return self.close > self.open

    @property
    def range(self):
        return self.high - self.low


@dataclass
class Signal:
    symbol: str
    direction: str
    strategy: str
    confidence: float
    risk_amount: float
    entry_price: float
    stop_loss: float
    take_profit: float
    timestamp: float
    notes: List[str] = field(default_factory=list)

    def to_dict(self):
        return {
            "id": f"{self.symbol}_{int(self.timestamp)}",
            "symbol": self.symbol,
            "direction": self.direction,
            "strategy": self.strategy,
            "confidence": round(self.confidence, 1),
            "risk_amount": self.risk_amount,
            "entry_price": self.entry_price,
            "stop_loss": round(self.stop_loss, 5),
            "take_profit": round(self.take_profit, 5),
            "timestamp": self.timestamp,
            "notes": self.notes,
        }


# ─── CANDLE BUILDER ───────────────────────────────────────────────────────────

class CandleBuilder:
    TIMEFRAMES = [60, 300, 3600]

    def __init__(self, symbol: str, history_size: int = 200):
        self.symbol = symbol
        self._open: Dict[int, Optional[Candle]] = {tf: None for tf in self.TIMEFRAMES}
        self.history: Dict[int, deque] = {
            tf: deque(maxlen=history_size) for tf in self.TIMEFRAMES
        }
        self._callbacks: List[Callable] = []

    def on_closed_candle(self, callback: Callable):
        self._callbacks.append(callback)

    def process_tick(self, tick: Tick) -> List[Candle]:
        closed = []
        for tf in self.TIMEFRAMES:
            candle_ts = (tick.timestamp // tf) * tf
            cur = self._open[tf]

            if cur is None:
                self._open[tf] = Candle(
                    symbol=tick.symbol, timeframe=tf,
                    open=tick.price, high=tick.price,
                    low=tick.price, close=tick.price,
                    timestamp=candle_ts,
                )
            elif candle_ts > cur.timestamp:
                cur.closed = True
                self.history[tf].append(cur)
                closed.append(cur)
                for cb in self._callbacks:
                    cb(cur)
                self._open[tf] = Candle(
                    symbol=tick.symbol, timeframe=tf,
                    open=tick.price, high=tick.price,
                    low=tick.price, close=tick.price,
                    timestamp=candle_ts,
                )
            else:
                cur.high = max(cur.high, tick.price)
                cur.low = min(cur.low, tick.price)
                cur.close = tick.price

        return closed

    def get_candles(self, timeframe: int, n: int = 50) -> List[Candle]:
        hist = list(self.history[timeframe])
        cur = self._open[timeframe]
        candles = hist[-n:]
        if cur:
            candles = candles + [cur]
        return candles


# ─── STRATEGIES ───────────────────────────────────────────────────────────────

class StrategyEngine:

    @staticmethod
    def detect_bos(candles: List[Candle]) -> Optional[Dict]:
        if len(candles) < 10:
            return None
        recent = candles[-10:]
        highs = [c.high for c in recent]
        lows = [c.low for c in recent]
        last_high = highs[-1]
        last_low = lows[-1]
        prev_high = max(highs[:-3])
        prev_low = min(lows[:-3])

        if last_high > prev_high * 1.0005:
            swing_size = (last_high - prev_high) / prev_high * 100
            return {
                "type": "BOS",
                "direction": "BUY",
                "strength": min(swing_size * 20, 30),
                "note": f"BOS Bullish: HH confirmed ({swing_size:.3f}%)",
            }
        if last_low < prev_low * 0.9995:
            swing_size = (prev_low - last_low) / prev_low * 100
            return {
                "type": "BOS",
                "direction": "SELL",
                "strength": min(swing_size * 20, 30),
                "note": f"BOS Bearish: LL confirmed ({swing_size:.3f}%)",
            }
        return None

    @staticmethod
    def detect_crt(candles_1h: List[Candle], candles_1m: List[Candle]) -> Optional[Dict]:
        if len(candles_1h) < 3 or len(candles_1m) < 5:
            return None
        h1 = candles_1h[-2]
        avg_range = sum(c.range for c in candles_1h[-10:-1]) / 9 if len(candles_1h) >= 10 else h1.range
        if h1.range < avg_range * 1.2:
            return None
        current_price = candles_1m[-1].close

        if current_price > h1.high:
            expansion = (h1.range / avg_range - 1) * 100
            return {
                "type": "CRT",
                "direction": "BUY",
                "strength": min(expansion * 2, 25),
                "note": f"CRT Breakout UP (range +{expansion:.1f}% avg)",
            }
        if current_price < h1.low:
            expansion = (h1.range / avg_range - 1) * 100
            return {
                "type": "CRT",
                "direction": "SELL",
                "strength": min(expansion * 2, 25),
                "note": f"CRT Breakout DOWN (range +{expansion:.1f}% avg)",
            }
        return None

    @staticmethod
    def detect_smc(candles: List[Candle]) -> Optional[Dict]:
        if len(candles) < 15:
            return None
        recent = candles[-15:]
        swing_high = max(c.high for c in recent[:-3])
        swing_low = min(c.low for c in recent[:-3])
        last = recent[-1]
        prev = recent[-2]

        if prev.high > swing_high and last.close < swing_high:
            return {
                "type": "SMC",
                "direction": "SELL",
                "strength": 25,
                "note": "SMC: Liquidity sweep above swing high → reversal",
            }
        if prev.low < swing_low and last.close > swing_low:
            return {
                "type": "SMC",
                "direction": "BUY",
                "strength": 25,
                "note": "SMC: Liquidity sweep below swing low → reversal",
            }
        return None

    @staticmethod
    def detect_sr(candles: List[Candle]) -> Optional[Dict]:
        if len(candles) < 20:
            return None
        recent = candles[-20:]
        resistance = max(c.high for c in recent[:-2])
        support = min(c.low for c in recent[:-2])
        price = candles[-1].close
        spread = resistance - support
        if spread == 0:
            return None

        if price > resistance * 0.9995:
            return {
                "type": "SR",
                "direction": "BUY",
                "strength": 15,
                "note": "SR Breakout above resistance",
            }
        if price < support * 1.0005:
            return {
                "type": "SR",
                "direction": "SELL",
                "strength": 15,
                "note": "SR Breakdown below support",
            }
        return None

    @staticmethod
    def get_trend_bias(candles_5m: List[Candle]) -> Optional[str]:
        if len(candles_5m) < 20:
            return None
        closes = [c.close for c in candles_5m[-20:]]
        ema_fast = sum(closes[-8:]) / 8
        ema_slow = sum(closes[-20:]) / 20
        if ema_fast > ema_slow * 1.0001:
            return "BUY"
        if ema_fast < ema_slow * 0.9999:
            return "SELL"
        return None

    @staticmethod
    def confirm_1m_momentum(candles_1m: List[Candle], direction: str) -> bool:
        if len(candles_1m) < 5:
            return False
        recent = candles_1m[-5:]
        bull_count = sum(1 for c in recent if c.is_bullish)
        if direction == "BUY":
            return bull_count >= 3
        return bull_count <= 2


# ─── SIGNAL ENGINE ────────────────────────────────────────────────────────────

class SignalEngine:
    def __init__(self, config: Dict, telegram=None):
        self.config = config
        self.telegram = telegram
        self.strategy = StrategyEngine()
        self.markets = config["markets"]
        self.risk = config["risk"]

        self.builders: Dict[str, CandleBuilder] = {}
        self.signals: deque = deque(maxlen=100)
        self.daily_losses = 0
        self.daily_wins = 0
        self.signal_callbacks: List[Callable] = []

        self.connected = False
        self.last_tick_time: Dict[str, float] = {}

        for symbol in self.markets:
            self.builders[symbol] = CandleBuilder(symbol)

    def on_signal(self, callback: Callable):
        self.signal_callbacks.append(callback)

    def _check_risk_limits(self) -> bool:
        return self.daily_losses < self.risk["max_daily_losses"]

    def _calculate_levels(self, candles_1m: List[Candle], direction: str):
        price = candles_1m[-1].close
        atr = sum(c.range for c in candles_1m[-14:]) / 14 if len(candles_1m) >= 14 else price * 0.001
        if direction == "BUY":
            sl = price - atr * 1.5
            tp = price + atr * 3.0
        else:
            sl = price + atr * 1.5
            tp = price - atr * 3.0
        return sl, tp

    def _evaluate_symbol(self, symbol: str) -> Optional[Signal]:
        if not self._check_risk_limits():
            return None

        builder = self.builders[symbol]
        candles_1m = builder.get_candles(60, 50)
        candles_5m = builder.get_candles(300, 50)
        candles_1h = builder.get_candles(3600, 50)

        if len(candles_1m) < 15:
            return None

        bias = self.strategy.get_trend_bias(candles_5m)
        if bias is None:
            return None

        bos = self.strategy.detect_bos(candles_1m)
        crt = self.strategy.detect_crt(candles_1h, candles_1m)
        smc = self.strategy.detect_smc(candles_1m)
        sr  = self.strategy.detect_sr(candles_1m)

        active = [s for s in [bos, crt, smc, sr] if s and s["direction"] == bias]
        if not active:
            return None

        has_structure = any(s["type"] in ("BOS", "SMC") for s in active)
        if not has_structure:
            return None

        if not self.strategy.confirm_1m_momentum(candles_1m, bias):
            return None

        confidence = min(50 + sum(s["strength"] for s in active), 95)
        strategy_names = " + ".join(s["type"] for s in active)
        notes = [s["note"] for s in active] + [f"5M bias: {bias}"]

        entry = candles_1m[-1].close
        sl, tp = self._calculate_levels(candles_1m, bias)

        return Signal(
            symbol=symbol,
            direction=bias,
            strategy=strategy_names,
            confidence=confidence,
            risk_amount=self.risk["risk_amount"],
            entry_price=entry,
            stop_loss=sl,
            take_profit=tp,
            timestamp=time.time(),
            notes=notes,
        )

    def _on_new_candle(self, candle: Candle):
        if candle.timeframe != 60:
            return
        signal = self._evaluate_symbol(candle.symbol)
        if signal:
            self.signals.appendleft(signal)
            logger.info(
                f"⚡ SIGNAL: {signal.symbol} {signal.direction} "
                f"({signal.strategy}) conf={signal.confidence:.0f}%"
            )
            for cb in self.signal_callbacks:
                cb(signal)
            if self.telegram:
                asyncio.create_task(self.telegram.send_signal(signal))

    async def _subscribe_ticks(self, ws, symbol: str):
        await ws.send(json.dumps({"ticks": symbol, "subscribe": 1}))

    async def _handle_message(self, message: str):
        try:
            data = json.loads(message)

            if data.get("msg_type") != "tick":
                return

            tick_data = data.get("tick")
            if not tick_data:
                return

            symbol = tick_data.get("symbol")
            quote  = tick_data.get("quote")
            epoch  = tick_data.get("epoch")

            if not symbol or quote is None or epoch is None:
                logger.warning(f"Incomplete tick data: {tick_data}")
                return

            tick = Tick(
                symbol=symbol,
                price=float(quote),
                timestamp=float(epoch),
            )

            self.last_tick_time[symbol] = tick.timestamp
            builder = self.builders.get(symbol)
            if builder:
                builder.process_tick(tick)

        except (json.JSONDecodeError, ValueError) as e:
            logger.error(f"Message parse error: {e}")
        except Exception as e:
            logger.error(f"Unexpected handler error: {e}", exc_info=True)

    async def run(self):
        ws_url = (
            f"{self.config['deriv']['ws_url']}"
            f"?app_id={self.config['deriv']['app_id']}"
        )
        logger.info(f"Connecting to Deriv WebSocket: {ws_url}")

        for symbol in self.markets:
            self.builders[symbol].on_closed_candle(self._on_new_candle)

        retry_delay = 5
        while True:
            try:
                async with websockets.connect(ws_url) as ws:
                    self.connected = True
                    logger.info("✅ Connected to Deriv WebSocket")
                    retry_delay = 5

                    for symbol in self.markets:
                        await self._subscribe_ticks(ws, symbol)
                        await asyncio.sleep(0.05)

                    async for message in ws:
                        await self._handle_message(message)

            except Exception as e:
                self.connected = False
                logger.error(f"WebSocket error: {e}. Reconnecting in {retry_delay}s...")
                await asyncio.sleep(retry_delay)
                retry_delay = min(retry_delay * 2, 60)

    def get_status(self) -> Dict:
        return {
            "connected": self.connected,
            "markets_active": len(self.last_tick_time),
            "total_markets": len(self.markets),
            "daily_wins": self.daily_wins,
            "daily_losses": self.daily_losses,
            "trading_allowed": self._check_risk_limits(),
            "signals_today": len(self.signals),
        }

    def get_signals(self, limit: int = 20) -> List[Dict]:
        return [s.to_dict() for s in list(self.signals)[:limit]]
