"""Build one year of the US model release locally.

    uv run python -m bedrock.publish.release.cli \
        --config_name 2026_usa_cornerstone_v1_0 \
        --import_emission_factors_version <ceda sha>

``--import_emission_factors_version`` turns ``use_import_emission_factors`` on
for this run, for configs that don't yet pin a ceda build. The year is the
config's ``model_base_year``. The Cover's version, date, authors, description and DOI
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


def _set_config(config_name: str, version: str | None) -> None:
    from bedrock.utils.config import usa_config as uc

    if version is None:
        uc.set_global_usa_config(config_name)
        return
    # The global config can be set once: load, turn the flag on, then set it.
    base = uc._load_usa_config_from_file_name(
        config_name if config_name.endswith('.yaml') else f'{config_name}.yaml'
    )
    cfg = uc.USAConfig.model_validate(
        {
            **base.model_dump(),
            'use_import_emission_factors': True,
            'import_emission_factors_version': version,
        }
    )
    uc.set_global_usa_config_object(cfg, source_label=f'{config_name}+ceda {version}')


@click.command(help='Build one year of the US model release: xlsx and metadata json.')
@click.option('--config_name', required=True, type=str)
@click.option(
    '--import_emission_factors_version',
    default=None,
    type=str,
    help='ceda build (sha) to use; turns use_import_emission_factors on.',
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
    help='Also put the workbook in the US Matrices Drive folder.',
)
@click.option(
    '--output_dir',
    default=None,
    type=str,
    help='Defaults to bedrock/publish/output/release/.',
)
def publish(
    config_name: str,
    import_emission_factors_version: str | None,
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
        upload_workbook,
        write_release,
    )

    if not GIT_HASH_LONG:
        raise RuntimeError('GIT_HASH_LONG is not set')
    t0 = time.time()
    _set_config(config_name, import_emission_factors_version)
    common.download_fba_on_api_error = True
    release = build_release(config_name, GIT_HASH_LONG)
    cover = Cover(dataset_version, description, doi, authors)
    paths = write_release(
        release,
        cover,
        output_dir or _DEFAULT_OUTPUT_DIR,
        template_path=template,
        internal=internal,
    )
    if upload_to_drive:
        drive_id = upload_workbook(paths['xlsx'])
        click.echo(f'https://drive.google.com/file/d/{drive_id}')
    logger.info('[TIMING] release built in %.1fs: %s', time.time() - t0, paths)
    for path in paths.values():
        click.echo(path)


if __name__ == '__main__':
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(name)s %(message)s')
    publish()
