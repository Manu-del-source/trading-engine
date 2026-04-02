"""
API Server - FastAPI REST + WebSocket endpoint for the dashboard
"""

import asyncio
import json
import logging
import time
from typing import Set

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
import uvicorn

logger = logging.getLogger(__name__)


class APIServer:
    def __init__(self, config: dict, engine):
        self.config = config
        self.engine = engine
        self.app = FastAPI(title="Deriv Signal Engine API")
        self.ws_clients: Set[WebSocket] = set()

        self._setup_cors()
        self._setup_routes()

        # Register callback to push signals to WS clients
        engine.on_signal(self._broadcast_signal)

    def _setup_cors(self):
        self.app.add_middleware(
            CORSMiddleware,
            allow_origins=self.config["cors_origins"],
            allow_credentials=True,
            allow_methods=["*"],
            allow_headers=["*"],
        )

    def _setup_routes(self):
        app = self.app

        @app.get("/health")
        async def health():
            return {"status": "ok", "timestamp": time.time()}

        @app.get("/status")
        async def status():
            return self.engine.get_status()

        @app.get("/signals")
        async def signals(limit: int = 20):
            return {"signals": self.engine.get_signals(limit)}

        @app.get("/markets")
        async def markets():
            return {
                "markets": self.engine.markets,
                "last_tick": self.engine.last_tick_time,
            }

        @app.websocket("/ws")
        async def websocket_endpoint(ws: WebSocket):
            await ws.accept()
            self.ws_clients.add(ws)
            logger.info(f"Dashboard client connected ({len(self.ws_clients)} total)")
            try:
                # Send initial state
                await ws.send_json({
                    "type": "init",
                    "status": self.engine.get_status(),
                    "signals": self.engine.get_signals(10),
                })
                # Heartbeat loop
                while True:
                    await asyncio.sleep(5)
                    await ws.send_json({
                        "type": "heartbeat",
                        "status": self.engine.get_status(),
                        "timestamp": time.time(),
                    })
            except WebSocketDisconnect:
                self.ws_clients.discard(ws)
                logger.info("Dashboard client disconnected")

    def _broadcast_signal(self, signal):
        """Push new signal to all connected dashboard clients."""
        payload = {"type": "signal", "signal": signal.to_dict()}
        dead = set()
        for ws in self.ws_clients:
            try:
                asyncio.create_task(ws.send_json(payload))
            except Exception:
                dead.add(ws)
        self.ws_clients -= dead

    async def run(self):
        config = uvicorn.Config(
            app=self.app,
            host=self.config["host"],
            port=self.config["port"],
            log_level="info",
        )
        server = uvicorn.Server(config)
        await server.serve()
