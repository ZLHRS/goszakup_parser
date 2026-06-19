from __future__ import annotations

import asyncio
import logging
import time

logger = logging.getLogger("app.concurrency")


class AdaptiveSemaphore:
    """
    A semaphore that adjusts its capacity dynamically based on success/error feedback.
    Uses AIMD (Additive Increase, Multiplicative Decrease) algorithm.
    """

    def __init__(
        self,
        min_limit: int,
        max_limit: int,
        initial_limit: int | None = None,
        backoff_factor: float = 0.5,
        name: str = "default",
    ) -> None:
        self.min_limit = max(1, min_limit)
        self.max_limit = max_limit
        self.current_limit = float(initial_limit or min_limit)
        self.backoff_factor = backoff_factor
        self.name = name

        self._available = self.current_limit
        self._condition = asyncio.Condition()
        
        self._last_adjust_time = time.perf_counter()
        self._success_count = 0

    @property
    def limit(self) -> int:
        return int(self.current_limit)

    async def __aenter__(self) -> AdaptiveSemaphore:
        async with self._condition:
            while self._available <= 0:
                await self._condition.wait()
            self._available -= 1
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        async with self._condition:
            self._available += 1
            self._condition.notify()

    def report_success(self) -> None:
        """Slowly increase limit (Additive Increase)."""
        self._success_count += 1
        
        # Every N successful requests, increase limit by 1
        # The higher the current limit, the more successes we need to increase it further
        threshold = max(2, int(self.current_limit / 2))
        
        if self._success_count >= threshold:
            old_limit = self.limit
            self.current_limit = min(float(self.max_limit), self.current_limit + 1.0)
            self._success_count = 0
            
            new_limit = self.limit
            if new_limit > old_limit:
                logger.info(
                    "Concurrency limit increased | name=%s | limit=%s -> %s",
                    self.name, old_limit, new_limit
                )
                # Note: we don't need to notify here because _available didn't change, 
                # but technically we just created a new "virtual" slot.
                # However, the slot only becomes available when _available is updated.
                self._available += (new_limit - old_limit)

    def report_error(self) -> None:
        """Quickly decrease limit (Multiplicative Decrease)."""
        old_limit = self.limit
        self.current_limit = max(float(self.min_limit), self.current_limit * self.backoff_factor)
        self._success_count = 0 # Reset progress
        
        new_limit = self.limit
        if new_limit < old_limit:
            logger.warning(
                "Concurrency limit decreased | name=%s | limit=%s -> %s",
                self.name, old_limit, new_limit
            )
            # Adjust _available to reflect the lost slots
            diff = old_limit - new_limit
            self._available -= diff
            # Note: _available can become negative here, which is fine, 
            # it just means new requests will wait until enough old ones finish.
