import math
import shutil
import subprocess
import uuid
from fractions import Fraction
from pathlib import Path

import numpy as np

from pipeline.nmfp_inference import NMFP_SAMPLE_RATE, segment_audio_windows

# Twitch replaces muted music with digital silence. Silent query windows match
# those stretches in every VOD, so they carry no evidence about the source.
SILENT_WINDOW_RMS = 1e-3


class QueryPreprocessor:
    def __init__(self, temp_dir: str):
        self.temp_dir = Path(temp_dir)
        self.temp_dir.mkdir(parents=True, exist_ok=True)

    def prepare(
        self,
        clip_path: str,
        duration_limit_seconds: float | None = None,
    ) -> str:
        src = Path(clip_path)
        if not src.exists():
            raise FileNotFoundError(f"Query clip not found: {clip_path}")

        if duration_limit_seconds is not None:
            duration_limit_seconds = float(duration_limit_seconds)
            if not math.isfinite(duration_limit_seconds) or duration_limit_seconds <= 0:
                raise ValueError("duration_limit_seconds must be a positive finite number")

        output_path = self.temp_dir / f"query_{uuid.uuid4().hex}.wav"
        cmd = [
            "ffmpeg",
            "-nostdin",
            "-protocol_whitelist",
            "file,pipe",
            "-i",
            str(src),
        ]
        if duration_limit_seconds is not None:
            cmd.extend(["-t", f"{duration_limit_seconds:.6f}"])
        cmd.extend(
            [
                "-vn",
                "-ar",
                str(NMFP_SAMPLE_RATE),
                "-ac",
                "1",
                "-c:a",
                "pcm_s16le",
                "-y",
                str(output_path),
                "-loglevel",
                "error",
            ]
        )

        try:
            result = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
            if result.returncode != 0 or not output_path.exists():
                raise RuntimeError("Could not preprocess input audio")
        except subprocess.TimeoutExpired as exc:
            output_path.unlink(missing_ok=True)
            raise RuntimeError("Input audio processing timed out") from exc
        except BaseException:
            output_path.unlink(missing_ok=True)
            raise

        return str(output_path)

    def audible_window_mask(self, wav_path: str) -> np.ndarray:
        """Return which NMFP windows of a prepared query contain sound."""

        import soundfile as sf

        audio, _sample_rate = sf.read(wav_path, dtype="float32", always_2d=False)
        windows = segment_audio_windows(np.asarray(audio, dtype=np.float32))
        if len(windows) == 0:
            return np.zeros(0, dtype=bool)
        return np.sqrt(np.mean(np.square(windows), axis=1)) >= SILENT_WINDOW_RMS

    def prepare_slowed(self, wav_path: str, speed: float) -> str:
        """Undo a pitch-raising speed-up by playing the query slower and lower."""

        import soundfile as sf
        from scipy.signal import resample_poly

        speed = float(speed)
        if not math.isfinite(speed) or speed <= 1:
            raise ValueError("speed must be a finite number above 1")
        ratio = Fraction(speed).limit_denominator(100)
        audio, sample_rate = sf.read(wav_path, dtype="float32", always_2d=False)
        slowed = resample_poly(np.asarray(audio, dtype=np.float32), ratio.numerator, ratio.denominator)
        output_path = self.temp_dir / f"query_{uuid.uuid4().hex}.wav"
        try:
            sf.write(
                output_path,
                np.clip(slowed, -1.0, 1.0),
                int(sample_rate),
                subtype="PCM_16",
            )
        except BaseException:
            output_path.unlink(missing_ok=True)
            raise
        return str(output_path)

    def cleanup(self, path: str) -> None:
        target = Path(path)
        if target.exists():
            target.unlink()

    def cleanup_all(self) -> None:
        if self.temp_dir.exists():
            shutil.rmtree(self.temp_dir, ignore_errors=True)
