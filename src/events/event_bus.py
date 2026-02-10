"""
Event bus for cross-cutting event distribution.

Maps to: org.apache.shardingsphere.mode.deliver.DeliverEventSubscriberRegistry
and the Guava EventBus used by ShardingSphere.

This module enables additional side effects (statistics refresh, cache
invalidation) to occur after configuration changes.
"""

from __future__ import annotations

import logging
from typing import Any, Callable, Dict, List, Type

logger = logging.getLogger(__name__)

Subscriber = Callable[[Any], None]


class EventBus:
    """Simple publish-subscribe event bus.

    Subscribers register for specific event types and are notified when
    events of that type are published.
    """

    def __init__(self) -> None:
        self._subscribers: Dict[Type, List[Subscriber]] = {}

    def register(self, event_type: Type, subscriber: Subscriber) -> None:
        """Register a subscriber for a specific event type.

        Args:
            event_type: The class of events to subscribe to.
            subscriber: Callable invoked with the event instance.
        """
        if event_type not in self._subscribers:
            self._subscribers[event_type] = []
        self._subscribers[event_type].append(subscriber)
        logger.debug("Subscriber registered for %s", event_type.__name__)

    def post(self, event: Any) -> None:
        """Publish an event to all registered subscribers.

        Args:
            event: The event instance to publish.
        """
        event_type = type(event)
        subscribers = self._subscribers.get(event_type, [])
        for subscriber in subscribers:
            try:
                subscriber(event)
            except Exception:
                logger.exception(
                    "Error in event subscriber for %s", event_type.__name__
                )
        if subscribers:
            logger.debug(
                "Published %s to %d subscriber(s)", event_type.__name__, len(subscribers)
            )
