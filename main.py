#!/usr/bin/env python3
"""
Deriv Synthetic Indices - Algorithmic Trading Signal Engine
Main entry point
"""

from dotenv import load_dotenv
load_dotenv()

import asyncio
import logging
import os
from engine.signal_engine import SignalEngine
from engine.telegram_bot import TelegramBot
from engine.api_server import APIServer

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(name)s: %(message)s'
)
logger = logging.getLogger(__name__)

# ─── CONFIG ───────────────────────────────────────────────────────────────────
CONFIG = {
    "deriv": {
        "app_id": os.getenv("DERIV_APP_ID", "1089"),   # Replace with your app_id
        "ws_url": "wss://ws.binaryws.com/websockets/v3",
    },
    "telegram": {
        "bot_token": os.getenv("TELEGRAM_BOT_TOKEN", ""),
        "chat_id": os.getenv("TELEGRAM_CHAT_ID", ""),
    },
    "risk": {
        "account_balance": 50.0,
        "risk_percent": 0.005,       # 0.5%
        "risk_amount": 0.25,
        "max_daily_losses": 3,
    },
    "api": {
        "host": "0.0.0.0",
        "port": int(os.getenv("PORT", 8000)),
        "cors_origins": ["*"],
    },
    "markets": [
        # Volatility Indices
        "R_10", "R_25", "R_50", "R_75", "R_100",
        "R_200", "R_300", "R_500", "R_1000",
        # Boom & Crash
        "BOOM300N", "BOOM500", "BOOM1000",
        "CRASH300N", "CRASH500", "CRASH1000",
        # 1-second Volatility
        "1HZ10V", "1HZ25V", "1HZ50V", "1HZ75V", "1HZ100V",
    ],
}


async def main():
    logger.info("🚀 Starting Deriv Signal Engine...")

    telegram = TelegramBot(
        token=CONFIG["telegram"]["bot_token"],
        chat_id=CONFIG["telegram"]["chat_id"],
    )

    engine = SignalEngine(
        config=CONFIG,
        telegram=telegram,
    )

    api = APIServer(
        config=CONFIG["api"],
        engine=engine,
    )

    await asyncio.gather(
        engine.run(),
        api.run(),
    )


if __name__ == "__main__":
    asyncio.run(main())
