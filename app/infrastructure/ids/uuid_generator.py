from uuid import UUID, uuid4


class UuidGenerator:
    def next(self) -> UUID:
        return uuid4()
