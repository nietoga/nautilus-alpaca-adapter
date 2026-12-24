"""Opt-in HTTPS notifications with a fixed payload and bounded delivery."""

import asyncio
import json
import logging
import os
from http.client import HTTPException
from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import Request, build_opener

from .transport import NoRedirect


class Alerts:
    def __init__(self, mode):
        path = os.getenv("ALPACA_ALERT_WEBHOOK_FILE")
        self.url = (
            Path(path).read_text().strip()
            if path
            else os.getenv("ALPACA_ALERT_WEBHOOK")
        )
        if self.url is not None:
            parts = urlsplit(self.url)
            if (
                parts.scheme != "https"
                or not parts.hostname
                or parts.username is not None
                or parts.fragment
            ):
                raise ValueError(
                    "Provide an HTTPS alert endpoint without userinfo or fragment"
                )
        self.mode = mode
        self.previous = {}
        self.started = None
        self.sent = {}

    def send(self, events):
        if not self.url:
            raise ValueError("Alert endpoint not configured")
        request = Request(
            self.url,
            json.dumps({"mode": self.mode, "events": events}).encode(),
            {"Content-Type": "application/json"},
        )
        with build_opener(NoRedirect()).open(request, timeout=3) as response:
            if not 200 <= response.status < 300:
                raise OSError("Notification rejected")

    async def poll(self, health, now):
        if not self.url:
            return
        if self.started is None:
            self.started = now
        status = health.status()
        events = []
        for key in (
            "position_mismatches_total",
            "allocation_mismatches_total",
            "order_mismatches_total",
            "unmanaged_orders_total",
            "stream_errors_total",
            "disconnects_total",
            "audit_failures_total",
            "risk_denials_total",
        ):
            if status.get(key, 0) > self.previous.get(key, 0):
                events.append(key.removesuffix("_total"))
        if status["unresolved"] and not self.previous.get("unresolved"):
            events.append("unresolved")
        if not status["ready"] and (
            self.previous.get("ready")
            or now - self.started >= 30
            and "unready" not in self.sent
        ):
            events.append("unready")
        if (
            status["ready"]
            and self.previous.get("ready") is False
            and "unready" in self.sent
        ):
            events.append("ready")
        self.previous = status
        events = [
            event for event in events if now - self.sent.get(event, float("-inf")) >= 30
        ]
        if not events:
            return
        self.sent.update(dict.fromkeys(events, now))
        try:
            await asyncio.to_thread(self.send, events)
            health.counts["alerts_sent_total"] += 1
        except OSError, HTTPException, ValueError:
            health.counts["alert_failures_total"] += 1
            logging.getLogger(__name__).warning("Alert delivery failed")
            for event in events:
                self.sent.pop(event, None)
            self.previous = {}
            await asyncio.sleep(5)
