from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from search.query_preprocessor import QueryPreprocessor


def test_prepare_outputs_exact_nmfp_wav_contract(tmp_path: Path) -> None:
    source = tmp_path / "input.mp4"
    source.write_bytes(b"media")
    preprocessor = QueryPreprocessor(str(tmp_path / "queries"))
    calls: list[list[str]] = []

    def fake_run(cmd, capture_output, text, timeout):
        assert capture_output is True
        assert text is True
        calls.append(cmd)
        Path(cmd[-3]).write_bytes(b"wav")
        return SimpleNamespace(returncode=0, stderr="")

    with patch("search.query_preprocessor.subprocess.run", side_effect=fake_run):
        result = Path(preprocessor.prepare(str(source)))

    assert result.exists()
    command = calls[0]
    assert command[command.index("-ar") + 1] == "8000"
    assert command[command.index("-ac") + 1] == "1"
    assert command[command.index("-c:a") + 1] == "pcm_s16le"


def test_prepare_caps_audio_at_video_duration(tmp_path: Path) -> None:
    source = tmp_path / "input.mp4"
    source.write_bytes(b"media")
    preprocessor = QueryPreprocessor(str(tmp_path / "queries"))
    calls: list[list[str]] = []

    def fake_run(cmd, capture_output, text, timeout):
        calls.append(cmd)
        Path(cmd[-3]).write_bytes(b"wav")
        return SimpleNamespace(returncode=0, stderr="")

    with patch("search.query_preprocessor.subprocess.run", side_effect=fake_run):
        result = Path(
            preprocessor.prepare(
                str(source),
                duration_limit_seconds=133.166667,
            )
        )

    assert result.exists()
    command = calls[0]
    assert command[command.index("-t") + 1] == "133.166667"
    assert "-vn" in command


def test_audible_window_mask_drops_digital_silence(tmp_path: Path) -> None:
    import numpy as np
    import soundfile as sf

    rate = 8000
    tone = 0.2 * np.sin(2 * np.pi * 440 * np.arange(2 * rate) / rate)
    wav = tmp_path / "query.wav"
    sf.write(wav, np.concatenate([np.zeros(2 * rate), tone]), rate, subtype="PCM_16")

    mask = QueryPreprocessor(str(tmp_path / "queries")).audible_window_mask(str(wav))

    # 4 s of audio gives 7 one-second windows at a half-second hop.
    assert mask.tolist() == [False, False, False, True, True, True, True]


def test_prepare_slowed_lengthens_audio_by_the_speed_factor(tmp_path: Path) -> None:
    import numpy as np
    import soundfile as sf

    rate = 8000
    wav = tmp_path / "query.wav"
    sf.write(wav, 0.1 * np.ones(4 * rate), rate, subtype="PCM_16")
    preprocessor = QueryPreprocessor(str(tmp_path / "queries"))

    slowed = Path(preprocessor.prepare_slowed(str(wav), 1.3))

    info = sf.info(slowed)
    assert info.samplerate == rate
    assert info.frames == round(4 * rate * 1.3)
    preprocessor.cleanup(str(slowed))
    assert not slowed.exists()
