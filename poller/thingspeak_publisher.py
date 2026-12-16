"""The ThingSpeak part: upload selected readings to a ThingSpeak channel.

ThingSpeak (thingspeak.mathworks.com) stores and charts data in the cloud.
A channel has up to 8 fields; config.json's "thingspeak.fields" maps each
field (field1..field8) to a reading name from register_map.json, e.g.
"field1": "battery_voltage".

Design notes:
- The free tier accepts one update per 15 seconds per channel, so updates are
  throttled to minimum_interval_seconds (never below 15) plus a 2 s safety
  margin, without slowing the Modbus poll loop, which keeps polling every few
  seconds.
- Each upload runs in a background thread, so a slow or offline network never
  delays reading the inverter. If an upload is still in progress when the next
  one is due, that sample is skipped rather than queued.
- The Write API key can be given in config.json or, to keep it out of files
  that get copied around, in the THINGSPEAK_WRITE_API_KEY environment variable
  (which takes precedence).
- ThingSpeak answers an update with the new entry ID, or "0" when it rejects
  it (e.g. sent too soon); rejections are logged.
"""

import logging
import os
import threading
import time
from datetime import datetime, timezone
from urllib.parse import urlencode
from urllib.request import Request, urlopen

PLACEHOLDER_KEY = "PASTE_YOUR_THINGSPEAK_WRITE_API_KEY_HERE"
# ThingSpeak times the 15 s limit by when requests arrive, and network delay
# varies, so updates sent exactly 15 s apart sometimes land 14.9 s apart and
# are rejected. Keep this much extra spacing.
SAFETY_MARGIN_SECONDS = 2.0
VALID_FIELDS = {f"field{i}" for i in range(1, 9)}


class ThingSpeakPublisher:
    """Throttled, non-blocking uploader of readings to one ThingSpeak channel."""

    UPDATE_URL = "https://api.thingspeak.com/update"

    def __init__(self, config, known_names):
        config = config or {}
        self.enabled = bool(config.get("enabled", False))
        self.api_key = (os.environ.get("THINGSPEAK_WRITE_API_KEY")
                        or config.get("write_api_key", "")).strip()
        self.url = config.get("update_url", self.UPDATE_URL)
        self.timeout = float(config.get("timeout_seconds", 5))
        self.minimum_interval = max(15.0, float(config.get("minimum_interval_seconds", 15))) + SAFETY_MARGIN_SECONDS
        self.last_attempt = 0.0
        self._sending = threading.Lock()   # held while an upload is in flight
        self._reported_ok = False
        self.fields = {}
        if not self.enabled:
            return

        for field, name in (config.get("fields") or {}).items():
            if field not in VALID_FIELDS:
                logging.warning("ThingSpeak: ignoring '%s' (field names are field1..field8)", field)
            elif name not in known_names:
                logging.warning("ThingSpeak: ignoring %s = '%s' (not a reading in register_map.json)",
                                field, name)
            else:
                self.fields[field] = name

        if not self.api_key or self.api_key == PLACEHOLDER_KEY:
            logging.warning("ThingSpeak is enabled but write_api_key is not set; publishing disabled")
            self.enabled = False
        elif not self.fields:
            logging.warning("ThingSpeak is enabled but no valid fields are configured; publishing disabled")
            self.enabled = False
        else:
            logging.info("ThingSpeak publishing every %.0f s: %s", self.minimum_interval,
                         ", ".join(f"{f}={n}" for f, n in sorted(self.fields.items())))

    def publish(self, sample):
        """Queue one sample for upload if the channel interval has elapsed.
        Returns at once; the upload happens in a background thread."""
        if not self.enabled:
            return
        now = time.monotonic()
        if now - self.last_attempt < self.minimum_interval:
            return
        if not self._sending.acquire(blocking=False):
            return   # previous upload still in progress: skip this one
        self.last_attempt = now

        payload = {"api_key": self.api_key}
        for field, name in self.fields.items():
            value = sample.get(name)
            if value is not None:
                payload[field] = value
        ts = sample.get("timestamp")
        if ts:
            # Stamp the entry with the reading's own time, not the upload time.
            payload["created_at"] = datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        if len(payload) <= 2:
            self._sending.release()
            logging.warning("ThingSpeak: none of the configured readings are in this sample")
            return
        threading.Thread(target=self._send, args=(payload,), daemon=True).start()

    def _send(self, payload):
        try:
            req = Request(self.url, data=urlencode(payload).encode("utf-8"),
                          headers={"Content-Type": "application/x-www-form-urlencoded"},
                          method="POST")
            with urlopen(req, timeout=self.timeout) as response:
                result = response.read().decode("utf-8").strip()
            if not result or result == "0":
                logging.warning("ThingSpeak rejected the update (response %r) - "
                                "check the Write API key and the 15 s limit", result)
                self._reported_ok = False
            elif not self._reported_ok:
                logging.info("ThingSpeak update OK (entry %s); further successes are not logged", result)
                self._reported_ok = True
        except Exception as exc:
            logging.warning("ThingSpeak upload failed: %s", exc)
            self._reported_ok = False
        finally:
            self._sending.release()
