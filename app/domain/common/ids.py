from typing import Protocol
from uuid import UUID


class IdGeneratorPort(Protocol):
    def next(self) -> UUID: ...
