import pytest

from app.generation import next_generation


def test_generation_persists_across_restarts(tmp_path):
    path = tmp_path / "data" / "generation"
    for expected in (1, 2, 3):
        assert next_generation(str(path)) == expected
        assert path.read_text() == str(expected)
    path.write_text("0\n")
    assert next_generation(str(path)) == 1


@pytest.mark.parametrize("data", [b"", b"  ", b"-1", b"broken", b"1.2", b"1_0", b"\xff"])
def test_corrupt_generation_prevents_start_without_overwrite(tmp_path, data):
    path = tmp_path / "generation"
    path.write_bytes(data)
    with pytest.raises(RuntimeError):
        next_generation(str(path))
    assert path.read_bytes() == data
