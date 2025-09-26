# This file is a part of Remoulade.
#
# Copyright (C) 2017,2018 CLEARTYPE SRL <bogdan@cleartype.io>
#
# Remoulade is free software; you can redistribute it and/or modify it
# under the terms of the GNU Lesser General Public License as published by
# the Free Software Foundation, either version 3 of the License, or (at
# your option) any later version.
#
# Remoulade is distributed in the hope that it will be useful, but WITHOUT
# ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
# FITNESS FOR A PARTICULAR PURPOSE. See the GNU Lesser General Public
# License for more details.
#
# You should have received a copy of the GNU Lesser General Public License
# along with this program.  If not, see <http://www.gnu.org/licenses/>.
from typing import Any, Dict, Optional, Set

from dramatiq.broker import Broker, MessageProxy
from dramatiq.common import current_millis
from dramatiq.message import Message
from dramatiq.results import Results
from dramatiq.results.backend import Missing, ResultBackend


class LocalBackend(ResultBackend):
    """An in-memory result backend. For use with LocalBroker only.

    We need to be careful here: if an actor store its results and never forget it, we may store all its results
    and never delete it. Resulting in a memory leak.
    """

    results: Dict[str, Any] = {}
    group_completions: Dict[str, Set[str]] = {}

    def _get(self, message_key: str):
        try:
            return self.results[message_key]
        except KeyError:
            return Missing

    def _store(self, message_keys, results, _):
        for message_key, result in zip(message_keys, results):
            self.results[message_key] = result

    def _delete(self, key: str):
        try:
            del self.results[key]
        except KeyError:
            pass

    def increment_group_completion(
        self, group_id: str, message_id: str, ttl: int
    ) -> int:
        group_completion_key = self.build_group_completion_key(group_id)
        completed = self.group_completions.get(group_completion_key, set()) | {
            message_id
        }
        self.group_completions[group_completion_key] = completed
        return len(completed)


class LocalBroker(Broker):
    """Broker that calculate the message result immediately

    It can only be used with LocalBackend as a result backend
    """

    def __init__(self, middleware=None):
        from dramatiq.middleware import default_middleware, Prometheus
        middleware = [m() for m in default_middleware if m != Prometheus]
        super().__init__(middleware)

    @property
    def local(self):
        return True

    def add_middleware(self, middleware, *, before=None, after=None):
        if isinstance(middleware, Results) and not isinstance(
            middleware.backend, LocalBackend
        ):
            raise RuntimeError(
                "LocalBroker can only be used with LocalBackend."
            )
        super().add_middleware(middleware)

    def emit_before(self, signal, *args, **kwargs):
        # A local broker should not catch any exception because we are not in a worker but in the main thread
        for middleware in self.middleware:
            getattr(middleware, "before_" + signal)(self, *args, **kwargs)

    def emit_after(self, signal, *args, **kwargs):
        for middleware in reversed(self.middleware):
            getattr(middleware, "after_" + signal)(self, *args, **kwargs)

    def consume(self, queue_name, prefetch=1, timeout=100):
        raise ValueError("LocalBroker is not destined to use with a Worker")

    def declare_queue(self, queue_name):
        self.emit_before("declare_queue", queue_name)
        self.queues[queue_name] = None
        self.emit_after("declare_queue", queue_name)

    def _apply_delay(self, message, delay: Optional[int] = None):
        if delay is not None:
            message_eta = current_millis() + delay
            message = message.copy(options={"eta": message_eta})
        return message

    def enqueue(
        self, message: "Message", *, delay: Optional[int] = None
    ) -> "Message":  # pragma: no cover
        """Enqueue a message on this broker.

        Parameters:
          message(Message): The message to enqueue.
          delay(int): The number of milliseconds to delay the message for.

        Returns:
          Message: Either the original message or a copy of it.
        """

        message = self._apply_delay(message, delay)
        self.emit_before("enqueue", message, delay)
        self.emit_after("enqueue", message, delay)

        message = self._enqueue(message, delay=delay)
        return message

    def _enqueue(self, message, *, delay=None):
        """Enqueue and compute a message.

        Parameters:
          message(Message): The message to enqueue
          delay(int): ignored
        """
        from dramatiq.middleware import SkipMessage
        actor = self.get_actor(message.actor_name)
        message_proxy = MessageProxy(message)
        try:
            self.emit_before("process_message", message_proxy)

            res = None
            if not message_proxy.failed:
                res = actor(*message_proxy.args, **message_proxy.kwargs)

            self.emit_after("process_message", message_proxy, result=res)
        except SkipMessage:
            self.emit_after("skip_message", message)

        except BaseException as e:
            self.emit_after("process_message", message_proxy, exception=e)
            raise
        finally:
            if message_proxy.failed:
                self.emit_before("nack", message)
                self.emit_after("nack", message)
            else:
                self.emit_before("ack", message)
                self.emit_after("ack", message)

        return message_proxy

    def flush(self, _):
        pass

    def flush_all(self):
        pass

    def join(self, *_):
        return
