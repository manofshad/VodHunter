from abc import ABC, abstractmethod

from sources.audio_chunk import AudioChunk


class AudioSource(ABC):
    @abstractmethod
    def start(self) -> None:
        pass

    @abstractmethod
    def next_chunk(self) -> AudioChunk | None:
        pass

    @abstractmethod
    def stop(self) -> None:
        pass

    @property
    @abstractmethod
    def creator_id(self) -> int | None:
        pass

    @property
    @abstractmethod
    def is_finished(self) -> bool:
        pass
