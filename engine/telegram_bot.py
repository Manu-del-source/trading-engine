"""
Telegram Bot - Signal delivery and command handling
"""

import aiohttp
import logging
from typing import Optional

logger = logging.getLogger(__name__)


class TelegramBot:
    BASE_URL = "https://api.telegram.org/bot{token}"

    def __init__(self, token: str, chat_id: str):
        self.token = token
        self.chat_id = chat_id
        self.enabled = bool(token and chat_id)
        if not self.enabled:
            logger.warning("Telegram not configured - signals will not be sent")

    def _url(self, method: str) -> str:
        return f"https://api.telegram.org/bot{self.token}/{method}"

    async def send_message(self, text: str, parse_mode: str = "HTML") -> bool:
        if not self.enabled:
            return False
        payload = {
            "chat_id": self.chat_id,
            "text": text,
            "parse_mode": parse_mode,
        }
        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(self._url("sendMessage"), json=payload) as resp:
                    if resp.status == 200:
                        return True
                    logger.error(f"Telegram error {resp.status}: {await resp.text()}")
                    return False
        except Exception as e:
            logger.error(f"Telegram send error: {e}")
            return False

    async def send_signal(self, signal) -> bool:
        direction_emoji = "🟢" if signal.direction == "BUY" else "🔴"
        confidence_bar = "█" * int(signal.confidence / 10) + "░" * (10 - int(signal.confidence / 10))

        text = (
            f"⚡ <b>TRADING SIGNAL</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"{direction_emoji} <b>Market:</b> {signal.symbol}\n"
            f"<b>Direction:</b> {signal.direction}\n"
            f"<b>Strategy:</b> {signal.strategy}\n"
            f"<b>Confidence:</b> {signal.confidence:.0f}% {confidence_bar}\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"<b>Entry:</b> {signal.entry_price:.5f}\n"
            f"<b>Stop Loss:</b> {signal.stop_loss:.5f}\n"
            f"<b>Take Profit:</b> {signal.take_profit:.5f}\n"
            f"<b>Risk:</b> ${signal.risk_amount:.2f}\n"
            f"━━━━━━━━━━━━━━━━━━\n"
        )

        if signal.notes:
            text += "<b>Analysis:</b>\n"
            for note in signal.notes[:3]:
                text += f"  • {note}\n"

        return await self.send_message(text)

    async def send_daily_summary(self, wins: int, losses: int, signals: int):
        winrate = (wins / (wins + losses) * 100) if (wins + losses) > 0 else 0
        total_pnl = (wins * 0.50) - (losses * 0.25)   # 2:1 RR approx

        text = (
            f"📊 <b>DAILY PERFORMANCE SUMMARY</b>\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"✅ Wins: {wins}\n"
            f"❌ Losses: {losses}\n"
            f"📈 Win Rate: {winrate:.1f}%\n"
            f"💰 Est. P&L: ${total_pnl:+.2f}\n"
            f"📡 Signals Generated: {signals}\n"
            f"━━━━━━━━━━━━━━━━━━\n"
            f"⚖️ Risk per trade: $0.25\n"
            f"🔒 Max daily losses: 3\n"
        )
        return await self.send_message(text)
