"""Uploading the release to Drive never drops years already published there."""

from __future__ import annotations

import json
import shutil
from pathlib import Path

import pytest
from click.testing import CliRunner

from bedrock.publish.release import cli, writer
from bedrock.utils.io import gcp


def _json(path: Path, years: list[str]) -> None:
    path.write_text(json.dumps({'years': {y: {} for y in years}}), encoding='utf-8')


@pytest.fixture
def drive(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A stand-in Drive folder: files in a directory, ids are their names."""
    folder = tmp_path / 'drive'
    folder.mkdir()
    monkeypatch.setattr(
        writer,
        '_drive_release_files',
        lambda: {p.name: p.name for p in folder.iterdir()},
    )
    monkeypatch.setattr(
        gcp,
        'download_drive_file',
        lambda file_id, pth: shutil.copy(folder / file_id, pth),
    )
    return folder


def _paths(out: Path) -> dict[str, str]:
    out.mkdir(exist_ok=True)
    return writer.release_paths(2017, '1.0-2026', str(out))


def test_upload_that_would_drop_a_year_raises(tmp_path: Path, drive: Path) -> None:
    paths = _paths(tmp_path / 'out')
    _json(drive / Path(paths['json']).name, ['2017', '2024'])
    _json(Path(paths['json']), ['2017'])
    with pytest.raises(ValueError, match=r"\['2024'\]"):
        writer.check_keeps_drive_years(paths)


def test_upload_keeping_every_year_passes(tmp_path: Path, drive: Path) -> None:
    paths = _paths(tmp_path / 'out')
    _json(drive / Path(paths['json']).name, ['2024'])
    _json(Path(paths['json']), ['2017', '2024'])
    writer.check_keeps_drive_years(paths)


def test_first_upload_passes(tmp_path: Path, drive: Path) -> None:
    paths = _paths(tmp_path / 'out')
    _json(Path(paths['json']), ['2017'])
    writer.check_keeps_drive_years(paths)


def test_pull_replaces_local_shared_files_with_drive(
    tmp_path: Path, drive: Path
) -> None:
    paths = _paths(tmp_path / 'out')
    _json(drive / Path(paths['json']).name, ['2018', '2024'])
    _json(Path(paths['json']), ['2017'])
    pulled = writer.pull_shared_files(paths)
    assert pulled == [Path(paths['json']).name]  # no parquet on Drive yet
    assert json.loads(Path(paths['json']).read_text())['years'].keys() == {
        '2018',
        '2024',
    }


def test_internal_build_cannot_upload() -> None:
    result = CliRunner().invoke(
        cli.publish,
        ['--year', '2024', '--ceda_version', 'abc', '--internal', '--upload_to_drive'],
    )
    assert result.exit_code != 0
    assert 'cannot be uploaded' in result.output
