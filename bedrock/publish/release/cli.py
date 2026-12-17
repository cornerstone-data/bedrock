"""Build one year of the US model release locally.

    uv run python -m bedrock.publish.release.cli --year 2024 --ceda_version <sha>

``--ceda_version`` is the ceda git sha in the names of its US files on GCS for
that year. The model config defaults to ``2026_usa_cornerstone_v1_0_{year}``;
``--config_name`` picks another, whose ``model_base_year`` must be ``--year``.
The Cover's version, date, authors, description and DOI
are the dataset's, set in ``writer.py``. GCS upload is not part of this command.
"""

# ruff: noqa: PLC0415
from __future__ import annotations

import logging
import os
import time

import click

import bedrock.utils.config.common as common
from bedrock.publish.release.writer import (
    DATASET_AUTHORS,
    DATASET_DESCRIPTION,
    DATASET_DOI,
    DATASET_VERSION,
)
from bedrock.utils.config.settings import GIT_HASH_LONG

logger = logging.getLogger(__name__)

_DEFAULT_OUTPUT_DIR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'output', 'release'
)


#: The model config for each release year, unless --config_name is given.
CONFIG_FOR_YEAR = '2026_usa_cornerstone_v1_0_{year}'


def _set_config(config_name: str, year: int) -> None:
    from bedrock.utils.config import usa_config as uc

    uc.set_global_usa_config(config_name)
    if uc.get_usa_config().model_base_year != year:
        raise click.BadParameter(
            f'{config_name} is for {uc.get_usa_config().model_base_year}, not {year}'
        )


@click.command(
    help='Build one year of the US model release: its xlsx, and its entries in the '
    'metadata json and parquet.'
)
@click.option('--year', required=True, type=int, help='Model year.')
@click.option(
    '--ceda_version',
    required=True,
    type=str,
    help='ceda git sha in the names of its US files on GCS for the year.',
)
@click.option(
    '--config_name',
    default=None,
    type=str,
    help=f'Model config; defaults to {CONFIG_FOR_YEAR}.',
)
@click.option('--dataset_version', default=DATASET_VERSION, help='Cover: Version.')
@click.option('--description', default=DATASET_DESCRIPTION, help='Cover: Description.')
@click.option('--doi', default=DATASET_DOI, help='Cover: DOI.')
@click.option('--authors', default=DATASET_AUTHORS, help='Cover: Authors.')
@click.option(
    '--template',
    default=None,
    type=str,
    help='Local copy of the dataset template; skips the Drive download.',
)
@click.option(
    '--internal',
    is_flag=True,
    help='Add the Source column to Contents (which model computes each table), '
    'for internal testing.',
)
@click.option(
    '--upload_to_drive',
    is_flag=True,
    help='Also put the workbook, metadata json and parquet in the US Matrices '
    'Drive folder.',
)
@click.option(
    '--output_dir',
    default=None,
    type=str,
    help='Defaults to bedrock/publish/output/release/.',
)
def publish(
    year: int,
    ceda_version: str,
    config_name: str | None,
    dataset_version: str,
    description: str,
    doi: str,
    authors: str,
    template: str | None,
    internal: bool,
    upload_to_drive: bool,
    output_dir: str | None,
) -> None:
    from bedrock.publish.release.writer import (
        Cover,
        build_release,
        pull_shared_files,
        release_paths,
        upload_release,
        write_release,
    )

    if internal and upload_to_drive:
        raise click.UsageError(
            '--internal adds the internal Source column; it is for local testing '
            'and cannot be uploaded to Drive.'
        )

    if not GIT_HASH_LONG:
        raise RuntimeError('GIT_HASH_LONG is not set')
    t0 = time.time()
    config_name = config_name or CONFIG_FOR_YEAR.format(year=year)
    _set_config(config_name, year)
    common.download_fba_on_api_error = True
    release = build_release(config_name, GIT_HASH_LONG, ceda_version)
    cover = Cover(dataset_version, description, doi, authors)
    out_dir = output_dir or _DEFAULT_OUTPUT_DIR
    if upload_to_drive:
        # Merge this year into every year already on Drive.
        planned = release_paths(year, dataset_version, out_dir)
        os.makedirs(out_dir, exist_ok=True)
        for name in pull_shared_files(planned):
            click.echo(f'merging into Drive\'s {name}')
    paths = write_release(
        release,
        cover,
        out_dir,
        template_path=template,
        internal=internal,
    )
    if upload_to_drive:
        for drive_id in upload_release(paths).values():
            click.echo(f'https://drive.google.com/file/d/{drive_id}')
    logger.info('[TIMING] release built in %.1fs: %s', time.time() - t0, paths)
    for path in paths.values():
        click.echo(path)


if __name__ == '__main__':
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(name)s %(message)s')
    publish()
