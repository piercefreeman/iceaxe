import pytest

from iceaxe import Channel


@pytest.mark.parametrize("name", ["", "a\0b", "a" * 64, "é" * 32])
def test_channel_rejects_invalid_names(name: str):
    with pytest.raises(ValueError, match="Channel names"):
        Channel[str](name, str)
