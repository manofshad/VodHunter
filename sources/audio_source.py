# main/audio_source.py
from abc import ABC, abstractmethod

from sources.audio_chunk import AudioChunk


class AudioSource(ABC):
    @abstractmethod
    def start(self) -> None:
        """Prepare the source (connect, spawn ffmpeg, open file, etc.)"""

    @abstractmethod
    def next_chunk(self) -> AudioChunk | None:
        """
        Return the next available AudioChunk.
        Return None if nothing is ready yet.
        """

    @abstractmethod
    def stop(self) -> None:
        """Clean shutdown and resource cleanup"""

    @property
    @abstractmethod
    def creator_id(self) -> int | None:
        """
        Creator identifier for rows emitted by this source.
        """

    @property
    @abstractmethod
    def is_finished(self) -> bool:
        """
        True if the source will never produce more chunks.
        """
