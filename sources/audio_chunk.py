from dataclasses import dataclass


@dataclass
class AudioChunk:
    audio_path: str
    offset_seconds: float
    duration_seconds: float
