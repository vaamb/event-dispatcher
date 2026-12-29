from __future__ import annotations

import logging

from ._pubsub import NoMessage, StupidPubSub
from .ABC import Dispatcher


class InMemoryDispatcher(Dispatcher):
    """A simple in memory Pub Sub-based event dispatcher

    This class implements an event dispatcher using StupidPubSub as the message
    broker. While Kombu is able to support an in-memory queue, this class
    remains a lighter alternative.

    :param namespace: The name of the dispatcher the events will be sent from
                      and sent to
    :param pubsub: A pub sub having at least the methods 'listen', 'publish' and
                   'subscribe'
    :param parent_logger: A logging.Logger instance. The dispatcher logger
                          will be set to 'parent_logger.namespace'
    """
    def __init__(
            self,
            namespace: str = "event_dispatcher",
            parent_logger: logging.Logger | None = None,
            reconnection: bool = True,
            debug: bool = False,
    ) -> None:
        super().__init__(namespace, parent_logger, reconnection, debug)
        self.pubsub = StupidPubSub(self.namespace)

    def _broker_reachable(self) -> bool:
        # Start from a fresh pubsub, the one of a previous run has been unlinked
        # from its broker and so is useless
        self.pubsub.broker.unlink(self.pubsub)
        self.pubsub = StupidPubSub(self.namespace)
        return True

    def _publish(
            self,
            namespace: str,
            payload: bytes | bytearray,
            ttl: int | None = None,
            timeout: int | float | None = None,
    ) -> None:
        self.pubsub.publish(namespace, payload)

    def _listen(self):
        self.pubsub.subscribe(self.namespace)
        while self.running:
            try:
                message = self.pubsub.listen(timeout=1)
            except NoMessage:
                pass
            except Exception as e:
                self.logger.exception(
                    f"Error while reading from queue. Error msg: {e.args}"
                )
            else:
                yield message

    def _handle_stop_signal(self, *args, **kwargs) -> None:
        super()._handle_stop_signal(*args, **kwargs)
        self.pubsub.broker.unlink(self.pubsub)
