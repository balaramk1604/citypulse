"""In-memory Pub/Sub simulation: at-least-once delivery, ack/nack, retries, dead-letter."""
from collections import deque


class Topic:
    def __init__(self, name, max_attempts=5):
        self.name, self.max_attempts = name, max_attempts
        self.queue = deque()      # [data, delivery_attempt]
        self.dead_letter = []     # (data, reason)

    def publish(self, data):
        self.queue.append([data, 0])

    def pull(self, n):
        batch = []
        while self.queue and len(batch) < n:
            msg = self.queue.popleft()
            msg[1] += 1
            batch.append(msg)
        return batch

    def nack(self, msg, reason):
        """Redeliver until max attempts, then move to the dead-letter topic."""
        if msg[1] >= self.max_attempts:
            self.dead_letter.append((msg[0], reason))
        else:
            self.queue.append(msg)

    @property
    def backlog(self):
        return len(self.queue)

# "Ack" is implicit: a pulled message that is not nacked is gone. The consumer only finishes
# a pull after the warehouse transaction commits; a crash before that is recovered by replaying
# the immutable landing file, and event_id keys make the replay harmless.
