"""Tests de common/persistence."""
import os

import pytest

from common.persistence import atomic_write


def test_atomic_write_roundtrip(tmp_path):
    path = tmp_path / "snapshot.bin"
    atomic_write(str(path), b"\x00\x01estado\xff")
    assert path.read_bytes() == b"\x00\x01estado\xff"


def test_atomic_write_overwrites_existing_file(tmp_path):
    path = tmp_path / "snapshot.bin"
    path.write_bytes(b"contenido viejo bastante mas largo")
    atomic_write(str(path), b"nuevo")
    assert path.read_bytes() == b"nuevo"


def test_atomic_write_ignores_leftover_tmp(tmp_path):
    path = tmp_path / "snapshot.bin"
    tmp = tmp_path / "snapshot.bin.tmp"
    tmp.write_bytes(b"basura de una caida anterior")
    atomic_write(str(path), b"bueno")
    assert path.read_bytes() == b"bueno"
    assert not tmp.exists()


def test_atomic_write_empty_data(tmp_path):
    path = tmp_path / "snapshot.bin"
    atomic_write(str(path), b"")
    assert path.exists()
    assert path.read_bytes() == b""


def test_atomic_write_failure_keeps_original(tmp_path, monkeypatch):
    path = tmp_path / "snapshot.bin"
    path.write_bytes(b"original")

    def failing_fsync(fd):
        raise OSError("disco lleno")

    monkeypatch.setattr(os, "fsync", failing_fsync)
    with pytest.raises(OSError):
        atomic_write(str(path), b"nuevo")
    assert path.read_bytes() == b"original"
