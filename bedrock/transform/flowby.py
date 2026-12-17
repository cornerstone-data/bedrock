# ruff: noqa: F841 unused variables
"""
The functions defined in this script can be applied to both
FlowByActivity and FlowBySector classes.
"""

import os
import posixpath
import re
from functools import partial, reduce
from typing import TYPE_CHECKING, Any, Literal, TypeVar, cast

import esupy.dqi
import esupy.processed_data_mgmt
import numpy as np
import pandas as pd

from bedrock.transform import literature_values
from bedrock.utils.config.common import get_catalog_info
from bedrock.utils.config.flowsa_yaml import load
from bedrock.utils.config.schema import dq_fields
from bedrock.utils.config.settings import (
    FBA_DIR,
    FBS_DIR,
    GCS_FLOWSA_DIR,
    NAME_SEP_CHAR,
    configpath,
    mappingpath,
)
from bedrock.utils.io.gcp import download_gcs_file, get_most_recent_from_bucket
from bedrock.utils.io.read import load_preprocessed_output
from bedrock.utils.logging.flowsa_log import log, vlog
from bedrock.utils.mapping.geo import (
    filtered_fips as geo_filtered_fips,
)
from bedrock.utils.mapping.geo import (
    get_all_fips as geo_get_all_fips,
)
from bedrock.utils.mapping.geo import (
    scale as geo_scale,
)
from bedrock.utils.mapping.location import fips_number_key
from bedrock.utils.mapping.sector import (
    convert_naics_year,
    map_target_sectors_to_less_aggregated_sectors,
)

if TYPE_CHECKING:
    from bedrock.transform.flowbysector import FlowBySector

FB = TypeVar('FB', bound='_FlowBy')
S = TypeVar('S', bound='_FlowBySeries')


with open(configpath / 'flowby_config.yaml') as f:
    flowby_config = load(f)
    # ^^^ Replaces schema.py


# TODO: Should this be in the flowsa __init__.py?
def get_flowby_from_config(
    name: str,
    config: dict[str, Any],
    external_config_path: str | None = None,
    download_sources_ok: bool = True,
) -> '_FlowBy':
    """
    Loads FBA or FBS dataframe from a config dictionary and attaches that
    dictionary to the FBA or FBS. Exists for convenience.

    :return: a FlowByActivity dataframe
    """
    from bedrock.extract.flowbyactivity import FlowByActivity  # noqa: PLC0415
    from bedrock.transform.flowbysector import FlowBySector  # noqa: PLC0415

    external_data_path = config.get('external_data_path')

    if config.get('data_format') == 'FBA':
        return FlowByActivity.return_FBA(
            full_name=name,
            config=config,
            download_ok=download_sources_ok,
            external_data_path=external_data_path,
        )
    elif config.get('data_format') == 'FBS':
        return FlowBySector.return_FBS(
            method=name,
            config=config,
            external_config_path=external_config_path,
            download_sources_ok=download_sources_ok,
            download_fbs_ok=download_sources_ok,
            external_data_path=external_data_path,
        )
    elif config.get('data_format') == 'FBS_outside_flowsa':
        return FlowBySector(  # todo: add convert_df_to_flowby=True?
            config['FBS_datapull_fxn'](
                config=config, external_config_path=external_config_path, full_name=name
            ),
            full_name=name,
            config=config,
        )
    else:
        log.critical(
            f'Unrecognized `config["data_format"] = '
            f'{config.get("data_format")}` for source {name}'
        )
        raise ValueError(
            f'Unrecognized data format {config.get("data_format")!r} for '
            f'source {name}, check assignment in '
            '.../flowsa/methods/method_status.yaml or assign '
            'within the method yaml. Data formats allowed: '
            '"FBA", "FBS", "FBS_outside_flowsa".'
        )


class _FlowBy(pd.DataFrame):
    _metadata = ['full_name', 'config']

    full_name: str
    config: dict[str, Any]

    def __init__(
        self,
        data: 'pd.DataFrame | _FlowBy | None' = None,
        *args: Any,
        # needs to initially be false bc otherwise all internal pandas fxns (.assign(), .copy()) trigger the code to run
        convert_df_to_flowby: bool = False,
        add_missing_columns: bool = True,
        fields: dict[str, Any] | None = None,
        column_order: list[str] | None = None,
        string_null: float | None = np.nan,
        **kwargs: Any,
    ) -> None:
        '''
        Extends pandas DataFrame. Attaches metadata if provided as kwargs and
        ensures that all columns described in flowby_config.yaml are present
        and of the correct datatype.

        All args and kwargs not specified above or in FBA/FBS metadata are
        passed to the DataFrame constructor.
        '''

        # Assign values to metadata attributes, checking the following sources,
        # in order: self, data, kwargs; then defaulting to an empty version of
        # the type specified in the type hints, or None.
        for attribute in self._metadata:
            if not hasattr(self, attribute):
                ann_type = self.__annotations__.get(attribute)
                default = ann_type() if ann_type is not None else None
                super().__setattr__(
                    attribute,
                    getattr(
                        data,
                        attribute,
                        kwargs.pop(attribute, default),
                    ),
                )
        # only runs if truly a pandas df and not retriggered due to .copy() or .assign()
        if isinstance(data, pd.DataFrame) and fields is not None:
            if convert_df_to_flowby and add_missing_columns:
                data = data.assign(
                    **{field: None for field in fields if field not in data.columns}
                )
            else:
                fields = {k: v for k, v in fields.items() if k in data.columns}

            fill_na_dict = {
                field: 0 if dtype in ['int', 'float'] else string_null
                for field, dtype in fields.items()
            }
            null_string_dict = {
                field: {
                    null: string_null
                    for null in ['nan', '<NA>', 'None', '', np.nan, pd.NA, None]
                }
                for field, dtype in fields.items()
                if dtype == 'object'
            }

            # avoid warning: "Downcasting object dtype arrays on .fillna, .ffill, .bfill is deprecated
            # and will change in a future version"
            with pd.option_context('future.no_silent_downcasting', True):
                data = (
                    data.fillna(fill_na_dict)
                    .infer_objects(copy=False)
                    .replace(null_string_dict)
                    .infer_objects(copy=False)
                    .astype(fields)
                )

        if (
            isinstance(data, pd.DataFrame)
            and column_order is not None
            and convert_df_to_flowby
        ):
            data = data[
                [c for c in column_order if c in data.columns]
                + [c for c in data.columns if c not in column_order]
            ]
        super().__init__(data, *args, **kwargs)  # type: ignore[call-arg]

    @property
    def _constructor(self) -> type['_FlowBy']:
        return _FlowBy

    @property
    def _constructor_sliced(self) -> type['_FlowBySeries']:
        return _FlowBySeries

    def __finalize__(  # type: ignore[misc]
        self, other: Any, method: str | None = None, **kwargs: Any
    ) -> '_FlowBy':
        '''
        Determines how metadata is propagated when using DataFrame methods.
        super().__finalize__() takes care of methods involving only one FlowBy
        object. Additional code below specifies how to propagate metadata under
        other circumstances, such as merging.

        merge: use metadata of left FlowBy
        concat: for full_name or config, use the shared portion (possibly
            '' or {}); for other _metadata (if any), use values from the
            first FlowBy
        '''
        self = super().__finalize__(other, method=method, **kwargs)

        # When merging, use metadata from left FlowBy
        if method == 'merge':
            for attribute in self._metadata:
                object.__setattr__(
                    self, attribute, getattr(other.left, attribute, None)
                )

        # When concatenating, use shared portion of full_name or config. For
        # other attributes, use metadata from the first FlowBy
        if method == 'concat':
            _name_list = []
            for i, n in enumerate(
                getattr(other.objs[0], 'full_name', '').split(NAME_SEP_CHAR)
            ):
                if all(
                    n == getattr(x, 'full_name', '').split(NAME_SEP_CHAR)[i]
                    for x in other.objs[1:]
                ):
                    _name_list.append(n)
                else:
                    break
            _full_name = NAME_SEP_CHAR.join(_name_list)

            _config = {
                k: v
                for k, v in getattr(other.objs[0], 'config', {}).items()
                if all(v == getattr(x, 'config', {}).get(k) for x in other.objs[1:])
            }
            object.__setattr__(self, 'full_name', _full_name)
            object.__setattr__(self, 'config', _config)
            for attribute in [
                x for x in self._metadata if x not in ['full_name', 'config']
            ]:
                object.__setattr__(
                    self, attribute, getattr(other.objs[0], attribute, None)
                )
        return self

    @property
    def source_name(self) -> str:
        return self.full_name.split('.', maxsplit=1)[0]

    @property
    def flow_col(self) -> str:
        return 'Flowable' if 'Flowable' in self else 'FlowName'

    @property
    def groupby_cols(self) -> list[str]:
        return [
            str(x)
            for x in self
            if self[x].dtype in ['int', 'object', 'int32', 'int64']
            and x not in ['Description', 'group_id']
        ]

    @classmethod
    def _getFlowBy(
        cls,
        file_metadata: esupy.processed_data_mgmt.FileMeta,
        download_ok: bool,
        flowby_generator: partial[Any],
        output_path: str,
        *,
        full_name: str | None = None,
        config: dict[str, Any] | None = None,
        external_data_path: str | None = None,
    ) -> '_FlowBy':

        attempt_list = (
            ['import local', 'download', 'generate']
            if download_ok
            else ['import local', 'generate']
        )

        for attempt in attempt_list:
            log.info(
                f'Attempting to {attempt} {file_metadata.name_data} '
                f'{file_metadata.category}'
            )
            pth = FBA_DIR if file_metadata.category == "FlowByActivity" else FBS_DIR
            if attempt == 'download':
                name = f'{file_metadata.name_data}.{file_metadata.ext}'
                sub_bucket = posixpath.join(GCS_FLOWSA_DIR, file_metadata.category)
                [
                    download_gcs_file(
                        name=n,
                        sub_bucket=sub_bucket,
                        pth=os.path.join(pth, n),
                    )
                    for n in get_most_recent_from_bucket(name, sub_bucket)
                ]
            if attempt == 'generate':
                flowby_generator()
            try:
                df = load_preprocessed_output(file_metadata, str(pth))
                log.info(
                    f'Successfully loaded {file_metadata.name_data} '
                    f'{file_metadata.category} from {output_path}'
                )
                break
            except FileNotFoundError:
                log.info(
                    f'{file_metadata.name_data} {file_metadata.category} '
                    f'not found in {pth}'
                )
        else:
            raise FileNotFoundError(
                f'{file_metadata.name_data} {file_metadata.category} '
                f'could not be found locally, downloaded, or generated'
            )
        fb = cls(
            df,
            full_name=full_name or '',
            config=config or {},
            convert_df_to_flowby=True,
        )
        return fb

    def convert_daily_to_annual(self: FB) -> FB:
        daily_list = ['/d', '/day']
        if any(self.Unit.str.endswith(tuple(daily_list))):
            log.info(
                f'Converting daily flows '
                f'{[unit for unit in self.Unit.unique() if any(x in unit for x in daily_list)]} '
                f'to annual'
            )
        return self.assign(
            FlowAmount=self.FlowAmount.mask(
                self.Unit.str.endswith(tuple(daily_list)), self.FlowAmount * 365
            ),
            Unit=self.Unit.apply(lambda x: x.split('/d', 1)[0]),
        )

    def standardize_units(self: FB, year: int | None = None) -> FB:
        exchange_rate = literature_values.get_Canadian_to_USD_exchange_rate(
            year or self.config['year']
        )

        conversion_table = pd.concat(
            [
                pd.read_csv(mappingpath / 'unit_conversion.csv'),
                pd.DataFrame(
                    [
                        {
                            'old_unit': 'Canadian Dollar',
                            'new_unit': 'USD',
                            'conversion_factor': 1 / exchange_rate,
                        }
                    ]
                ),
            ]
        )
        # avoid warning: "Downcasting object dtype arrays on .fillna, .ffill, .bfill is deprecated
        # and will change in a future version"
        with pd.option_context('future.no_silent_downcasting', True):
            standardized = (
                self.assign(Unit=self.Unit.str.strip())
                .merge(
                    conversion_table, how='left', left_on='Unit', right_on='old_unit'
                )
                .assign(
                    Unit=lambda x: x.new_unit.mask(x.new_unit.isna(), x.Unit),
                    conversion_factor=lambda x: x.conversion_factor.fillna(1),
                    FlowAmount=lambda x: x.FlowAmount * x.conversion_factor,
                )
                .drop(columns=['old_unit', 'new_unit', 'conversion_factor'])
            )

        standardized_units = list(conversion_table.new_unit.unique())

        if any(~standardized.Unit.isin(standardized_units)):
            unstandardized_units = [
                unit
                for unit in standardized.Unit.unique()
                if unit not in standardized_units
            ]
            log.warning(
                f'Some units in {standardized.full_name} not '
                f'standardized by standardize_units(): '
                f'{unstandardized_units}.'
            )

        return standardized

    def function_socket(self: FB, socket_name: str, *args: Any, **kwargs: Any) -> FB:
        '''
        Allows us to define positions ("sockets") in method chains where a user
        defined function can be applied to the FlowBy. Such functions should
        take as their first argument a FlowBy, and return a FlowBy. Most of the
        existing functions in various source.py files that are used in this way
        already work, since they take, and return, DataFrames. If passed a
        FlowBy, they generally therefore return a FlowBy.

        :param socket_name: str, the key in self.config where the function (or
            list of functions) to be applied is found.
        :param *args, **kwargs: passed indiscriminately to the function or
            functions specified in self.config[socket_name].
        :return: transformed FlowBy dataset
        '''
        if socket_name in self.config:
            if isinstance(self.config[socket_name], list):
                return reduce(
                    lambda fb, func: fb.pipe(func, *args, **kwargs),
                    self.config[socket_name],
                    self,
                )
            else:
                return self.config[socket_name](self, *args, **kwargs)
        else:
            return self

    def conditional_method(
        self: FB, condition: bool, method: str, *args: Any, **kwargs: Any
    ) -> FB:
        '''
        Conditionally calls the specified method of the calling FlowBy.
        Additional args and kwargs are passed to the method
        :param condition: bool, condition under which the given method should
            be called
        :param function: str, name of FlowBy or DataFrame method
        :return: self.method(*args, **kwargs) if condition is True, else self
        '''
        if condition:
            return getattr(self, method)(*args, **kwargs)
        else:
            return self

    def convert_fips_to_geoscale(
        self: FB,
        target_geoscale: str | geo_scale | None = None,
        column: str = 'Location',
    ) -> FB:
        """
        Sets FIPS codes to 5 digits by zero-padding FIPS codes at the specified
        geoscale on the right (county geocodes are unmodified, state codes are
        generally padded with 3 zeros, and the "national" FIPS code is set to
        00000)
        :param to_geoscale: str, target geoscale
        :param column: str, column of FIPS codes to convert.
            Default = 'Location'
        :return: FlowBy dataset with 5 digit geo
        """
        target_geoscale = target_geoscale or self.config.get('geoscale')
        if isinstance(target_geoscale, str):
            target_geoscale = geo_scale.from_string(target_geoscale)  # type: ignore[arg-type]

        if target_geoscale == geo_scale.NATIONAL:
            return self.assign(**{column: geo_filtered_fips('national').FIPS.values[0]})
        elif target_geoscale == geo_scale.STATE:
            return self.assign(
                **{column: self[column].str.slice_replace(start=2, repl='000')}
            )
        elif target_geoscale == geo_scale.COUNTY:
            return self
        else:
            log.error(f'No FIPS level corresponds to {target_geoscale}')
            return self

    def select_by_fields(
        self: FB,
        selection_fields: dict[str, Any] | None = None,
        exclusion_fields: dict[str, Any] | None = None,
        skip_select_by: bool = False,
        assign_fields: dict[str, Any] | None = None,
    ) -> FB:
        '''
        Filter the calling FlowBy dataset according to the 'selection_fields'
        dictionary from the calling datasets config dictionary. If such a
        dictionary is not given, the calling dataset is returned unchanged.

        The selection_fields dictionary should associate FBA or FBS
        fields/column names with lists of the values to be selected from
        each column. For example:

        selection_fields:
          FlowName:
            - CO2
            - CH4

        If only a single value is to be selected from a given column, it may
        be given as a string scalar value instead of a single-element list:

        selection_fields:
          FlowName: CO2

        Alternatively, instead of a list of values, a dictionary may be
        given which associates the values to select with a replacement value:

        selection_fields:
          FlowName:
            CO2: Carbon Dioxide
            CH4: Methane

        Finally, if the selection_fields dictionary contains the keys
        'Activity' or 'Sector', rows which contain the given values in either
        the relevant ...ProducedBy or ...ConsumedBy columns will be selected.
        Alternatively, if the selection_fields dictionary contains the keys
        'PrimaryActivity' or 'PrimarySector', the relevant column(s) will be
        added using _FlowBy.add_primary_secondary_columns(), and the selection
        made based on 'PrimaryActivity' or 'PrimarySector', as specified.
        Selecting on secondary activities or sectors is not supported.

        Similarly, can use 'exclusion_fields' to remove particular data in the
        same manner.

        Use 'assign_fields' to assign column values
        '''
        if skip_select_by:
            return self
        exclusion_fields = exclusion_fields or self.config.get('exclusion_fields', {})
        exclusion_fields = {
            k: [v] if not isinstance(v, (list, dict)) else v
            for k, v in exclusion_fields.items()
        }
        for field, values in exclusion_fields.items():
            if field == 'conditional':
                qry = ' & '.join(
                    [
                        "({} in {})".format(
                            k, [v] if not isinstance(v, (list, dict)) else v
                        )
                        for k, v in exclusion_fields['conditional'].items()
                    ]
                )
                self = self.query(f'~({qry})')
            else:
                if field not in self:
                    log.warning(f'{field} not found, can not apply ' 'exclusion_fields')
                else:
                    self = self.query(f'{field} not in @values')

        # assign column values as defined in FBS method yaml
        assign_fields = assign_fields or self.config.get('assign_fields', {})
        for field, values in assign_fields.items():
            self = self.assign(**{f"{field}": values})

        # subset FBA by selection fields identified in FBS yaml
        selection_fields_resolved: dict[str, Any] | None = (
            selection_fields or self.config.get('selection_fields')
        )

        if selection_fields_resolved is None or selection_fields_resolved == 'null':
            return self

        selection_fields = selection_fields_resolved

        selection_fields = {
            k: [v] if not isinstance(v, (list, dict)) else v
            for k, v in selection_fields.items()
        }

        if 'PrimaryActivity' in selection_fields:
            self = self.add_primary_secondary_columns('Activity').drop(
                columns='SecondaryActivity'
            )
        if 'PrimarySector' in selection_fields:
            self = self.add_primary_secondary_columns('Sector').drop(
                columns='SecondarySector'
            )

        special_fields = {
            k: v for k, v in selection_fields.items() if k in ['Activity', 'Sector']
        }
        other_fields = {
            k: v for k, v in selection_fields.items() if k not in ['Activity', 'Sector']
        }

        filtered_fb = self.copy()
        for field, values in special_fields.items():
            check_values = (
                [*values.keys(), *values.values()]
                if isinstance(values, dict)
                else values
            )
            filtered_fb = filtered_fb.query(
                f'{field}ProducedBy in @check_values '
                f'| {field}ConsumedBy in @check_values'
            )
        for field, values in other_fields.items():
            check_values = (
                [*values.keys(), *values.values()]
                if isinstance(values, dict)
                else values
            )
            filtered_fb = filtered_fb.query(f'{field} in @check_values')

        if filtered_fb.empty:
            log.warning(f'{filtered_fb.full_name} FBA is empty')

        for k in ['Activity', 'Sector']:
            if isinstance(other_fields.get(f'Primary{k}'), dict):
                if isinstance(special_fields.get(k), dict):
                    special_fields[k].update(other_fields.pop(f'Primary{k}'))
                else:
                    special_fields[k] = other_fields.pop(f'Primary{k}')

        replace_dict = {
            **{
                f'{k}ProducedBy': v
                for k, v in special_fields.items()
                if isinstance(v, dict)
            },
            **{
                f'{k}ConsumedBy': v
                for k, v in special_fields.items()
                if isinstance(v, dict)
            },
            **{k: v for k, v in other_fields.items() if isinstance(v, dict)},
        }

        with pd.option_context('future.no_silent_downcasting', True):
            replaced_fb = (
                filtered_fb.replace(replace_dict)
                .infer_objects(copy=False)
                .drop(columns=['PrimaryActivity', 'PrimarySector'], errors='ignore')
                .reset_index(drop=True)
            )
        # Reset blank values to nan
        for k in replace_dict.keys():
            if all(replaced_fb[k] == ''):
                replaced_fb[k] = np.nan

        return replaced_fb

    def aggregate_flowby(
        self: FB,
        columns_to_group_by: list[str] | None = None,
        columns_to_average: list[str] | None = None,
        retain_zeros: bool = False,
        aggregate_ratios: bool = False,
    ) -> FB:
        """
        Aggregates (sums) FlowBy 'FlowAmount' column based on group_by_columns
        and generates weighted average values based on FlowAmount values
        for other columns
        :param columns_to_group_by: list, names of columns to group by. If not
            provided, all columns not of 'float' data type will be used, except
            'Description'.
        :param columns_to_average: list, names of columns for which an average,
            weighted by 'FlowAmount', should be calculated. If not provided,
            all columns of 'float' data type will be used, except 'FlowAmount'.
        :return: FlowBy, with aggregated columns
        """
        # if units are rates or ratios, do not aggregate
        if (self['Unit'].str.contains('/').any()) and (aggregate_ratios is False):
            log.info(
                f"At least one row is a rate or ratio with units "
                f"{self['Unit'].unique().tolist()}, returning df "
                f"without aggregating"
            )
            return self

        if columns_to_group_by is None:
            columns_to_group_by = self.groupby_cols
        if columns_to_average is None:
            columns_to_average = [
                x
                for x in self.columns
                if self[x].dtype == 'float' and x != 'FlowAmount'
            ]

        if not retain_zeros:
            self = self.query('FlowAmount != 0')
            # ^^^ keep rows of zero values

        fb = self.drop(
            columns=[
                c
                for c in self.columns
                if c not in ['FlowAmount', *columns_to_average, *columns_to_group_by]
            ]
        )
        if len(self) == 0:
            log.warning('Error, dataframe is empty')
            return self
        aggregated = (
            fb.assign(
                **{f'_{c}_weighted': fb[c] * fb.FlowAmount for c in columns_to_average},
                **{
                    f'_{c}_weights': fb.FlowAmount * fb[c].notnull()
                    for c in columns_to_average
                },
            )
            .groupby(columns_to_group_by, dropna=False)
            .agg("sum")
            .reset_index()
        )
        aggregated = aggregated.assign(
            **{
                c: (aggregated[f'_{c}_weighted'] / aggregated[f'_{c}_weights'])
                for c in columns_to_average
            }
        ).drop(
            columns=(
                [
                    *[f'_{c}_weighted' for c in columns_to_average],
                    *[f'_{c}_weights' for c in columns_to_average],
                ]
            )
        )
        aggregated = aggregated.astype(
            {
                column: type
                for column, type in set(
                    [
                        *flowby_config['all_fba_fields'].items(),
                        *flowby_config['all_fbs_fields'].items(),
                    ]
                )
                if column in aggregated
            }
        )
        # ^^^ Need to convert back to correct dtypes after aggregating;
        #     otherwise, columns of NaN will become float dtype.

        # reset the group total after aggregating
        if 'group_total' in self.columns:
            aggregated = aggregated.assign(group_total=aggregated['FlowAmount'])

        # check flowamounts equal after aggregating
        self_flow = self['FlowAmount'].sum()
        agg_flow = aggregated['FlowAmount'].sum()
        if not np.isclose(agg_flow, self_flow):
            percent_diff = (
                ((agg_flow - self_flow) / self_flow) * 100 if self_flow else np.nan
            )
            log.warning(
                'There is an error in aggregating dataframe, as new '
                f'flow totals do not match original dataframe '
                f'flowtotals, there is a {percent_diff:.6f}% difference '
                f'(pre={self_flow}, post={agg_flow}).'
            )

        return aggregated  # type: ignore[return-value]

    def attribute_flows_to_sectors(
        self: FB,
        external_config_path: str | None = None,
        download_sources_ok: bool = True,
    ) -> FB:
        """
        The calling FBA has its activities mapped to sectors, then its flows
        attributed to those sectors, by the methods specified in the calling
        FBA's configuration dictionary.
        """

        # look for the "attribute" key in the FBS yaml, which will exist if
        # there are multiple, non-recursive attribution methods applied to a
        # data source
        if "attribute" in self.config:
            attribute_config = self.config.get('attribute')
        # if there is only a single attribution source (or if attribution is
        # fully recursive), then load the config file as is
        else:
            attribute_config = self.config.copy()

        if isinstance(attribute_config, dict):
            attribute_config = [attribute_config]
        assert isinstance(attribute_config, list)

        for index, step_config in enumerate(attribute_config):
            validate = True
            grouped = (
                self.reset_index(drop=True)
                .reset_index(names='group_id')
                .assign(group_total=lambda x: x.FlowAmount)
            )
            if len(grouped) == 0:
                log.warning(f'No data remaining in {self.full_name}.')
                return self
            if index > 0:
                # On subsequent attributions, do not re-clean or append
                # additional sector columns
                fb = grouped.copy()
            elif self.config['data_format'] in ['FBA', 'FBS_outside_flowsa']:
                fb = (
                    grouped.map_to_sectors(  # type: ignore[operator]
                        target_year=self.config['target_schema_year'],
                        external_config_path=external_config_path,
                    )
                    .function_socket(
                        'clean_fba_w_sec', attr=self.config, method=self.config
                    )
                    .rename(columns={'SourceName': 'MetaSources'})
                )
            elif self.config['data_format'] in ['FBS']:
                # ensure sector year of loaded FBS matches target sector year
                if 'NAICS' in grouped['SectorSourceName'][0]:
                    if (
                        f"NAICS_{self.config['target_schema_year']}_Code"
                        != grouped['SectorSourceName'][0]
                    ):
                        grouped = convert_naics_year(  # type: ignore[assignment]
                            grouped,
                            f"NAICS_{self.config['target_schema_year']}_Code",
                            grouped['SectorSourceName'][0],
                            dfname=self.full_name,
                        )
                else:
                    log.warning(
                        'Have not implemented year conversions for data other than NAICS'
                    )
                # convert to proper industry spec.
                fb = grouped.sector_aggregation()  # type: ignore[operator]

            # subset the fb configuration so it only includes the
            # attribution_method currently being assessed - rather than all
            # consecutive attribution methods/info
            parent_config = {
                k: v
                for k, v in self.config.items()
                if k not in ['activity_sets', 'clean_fba_before_activity_sets']
                and not k.startswith('_')
            }

            fb.config = {**parent_config, **step_config}

            attribution_method = step_config.get('attribution_method', 'direct')
            if 'attribution_source' in step_config:
                if isinstance(step_config['attribution_source'], str):
                    attribution_name = step_config['attribution_source']
                else:
                    for k, v in step_config['attribution_source'].items():
                        attribution_name = k

            if attribution_method in ['direct', 'inheritance', 'equal']:
                fb = fb.assign(AttributionSources='Direct')
            else:
                fb = fb.assign(AttributionSources=attribution_name)

            attributed_fb: _FlowBy
            if attribution_method == 'proportional':
                log.info(
                    f"Proportionally attributing {self.full_name} to "
                    f"target sectors with {attribution_name}"
                )
                attribution_fbs = fb.load_prepare_attribution_source(
                    attribution_config=step_config,
                    download_sources_ok=download_sources_ok,
                )
                attributed_fb = fb.proportionally_attribute(attribution_fbs)
                if _nested_source_retains_sets(step_config):
                    attributed_fb = attributed_fb.split_by_nested_activity_sets(
                        attribution_fbs
                    )

            elif attribution_method == 'multiplication':
                log.info(f"Multiplying {self.full_name} by {attribution_name}")
                attribution_fbs = fb.load_prepare_attribution_source(
                    attribution_config=step_config,
                    download_sources_ok=download_sources_ok,
                )
                attributed_fb = fb.multiplication_attribution(attribution_fbs)

            elif attribution_method == 'division':
                log.info(f"Dividing {self.full_name} by {attribution_name}")
                attribution_fbs = fb.load_prepare_attribution_source(
                    attribution_config=step_config,
                    download_sources_ok=download_sources_ok,
                )
                attributed_fb = fb.division_attribution(attribution_fbs)

            elif attribution_method == 'inheritance':
                log.info(
                    f'Directly attributing {self.full_name} to sectors, '
                    f'child sectors inherit parent values.'
                )
                attributed_fb = fb.copy()

            elif attribution_method == 'equal':
                log.info(f"Equally attributing {self.full_name} to " f"target sectors.")
                attributed_fb = fb.equally_attribute()

            elif attribution_method != 'direct':
                log.error(
                    f'Attribution method for {fb.full_name} not '
                    f'recognized: {attribution_method}'
                )
                raise ValueError(
                    f'Attribution method for {fb.full_name} not '
                    f'recognized: {attribution_method}'
                )

            else:
                if all(fb.groupby('group_id')['group_id'].agg('count') == 1):
                    log.info(
                        f'No allocation needed for {fb.full_name} at '
                        f'the given industry aggregation level.'
                    )
                    attributed_fb = fb.copy()
                    validate = False
                else:
                    # issue warning if the attribution method is missing
                    # from the method yaml
                    if step_config.get('attribution_method') is None:
                        log.warning(
                            f'No allocation method specified for '
                            f'{fb.full_name}. Using equal allocation '
                            f'as default.'
                        )
                    # issue warning if "direct" attribution is specified,
                    # but the method requires an "equal" allocation
                    elif not all(fb.groupby('group_id')['group_id'].agg('count') == 1):
                        log.warning(
                            f'Allocation of {fb.full_name} includes '
                            f'1:many mappings of activities:sectors. '
                            f'Using "equal" attribution instead of '
                            f'"direct".'
                        )
                    log.info(
                        f"Equally allocating {self.full_name} to " f"target sectors."
                    )
                    attributed_fb = fb.equally_attribute()

            # depending on att method, check that new df values equal
            # original df values
            if validate and attribution_method not in [
                'multiplication',
                'inheritance',
                'division',
            ]:
                # todo: add results from this if statement to validation log
                validation_fb = attributed_fb.assign(
                    validation_total=(
                        attributed_fb.groupby('group_id')['FlowAmount'].transform('sum')
                    )
                )
                if not np.allclose(
                    validation_fb.group_total,
                    validation_fb.validation_total,
                    equal_nan=True,
                ):
                    errors = validation_fb.query('validation_total != group_total')[
                        [
                            'group_id',
                            'ActivityProducedBy',
                            'ActivityConsumedBy',
                            'SectorProducedBy',
                            'SectorConsumedBy',
                            'Location',
                            'FlowAmount',
                            'group_total',
                            'validation_total',
                        ]
                    ]
                    log.error(
                        f'Errors in attributing flows from '
                        f'{self.full_name}:\n{errors}'
                    )
                # calculate the percent change in df caused by attribution
                fbsum = (fb[['group_id', 'group_total']].drop_duplicates())[
                    'group_total'
                ].sum()
                attsum = (
                    validation_fb[['group_id', 'validation_total']].drop_duplicates()
                )['validation_total'].sum()
                percent_change = round(((attsum - fbsum) / fbsum) * 100, 3)
                if percent_change == 0:
                    log.info(
                        f"No change in {self.full_name} FlowAmount after "
                        "attribution."
                    )
                else:
                    log.warning(
                        f"Percent change in {self.full_name} after "
                        f"attribution is {percent_change}%"
                    )

            # run function to clean fbs after attribution
            attributed_fb = attributed_fb.function_socket('clean_fba_after_attribution')

            # Drop columns created for disaggregation, plus any
            # specified in the config file
            self = attributed_fb.drop(  # type: ignore[assignment]
                columns=[
                    'group_id',
                    'group_total',
                    'group_count',
                    'FlowAmount_ds',
                    'factor',
                    'Suppressed',
                    'descendants',
                ],
                errors='ignore',
            ).drop(columns=step_config.get('drop_columns', []))

        return self

    def activity_sets(self) -> list['_FlowBy']:
        '''
        This function breaks up an FBA dataset into its activity sets, if its
        config dictionary specifies activity sets, and returns a list of the
        resulting FBAs. Otherwise, it returns a list containing the calling
        FBA.

        Activity sets are determined by the selection_field key under each
        activity set name. An error will be logged if any rows from the calling
        FBA are assigned to multiple activity sets.
        '''
        if 'activity_sets' not in self.config:
            return [self]

        log.info(f'Splitting {self.full_name} into activity sets')
        activities = self.config['activity_sets']
        parent_config = {
            k: v
            for k, v in self.config.items()
            if k not in ['activity_sets', 'clean_fba_before_activity_sets']
            and not k.startswith('_')
        }
        parent_df = self.reset_index(names='row')

        child_df_list: list[_FlowBy] = []
        assigned_rows: set[Any] = set()
        for activity_set, activity_config in activities.items():
            log.info(f'Creating subset for {activity_set}')

            child_df = parent_df.add_full_name(
                f'{parent_df.full_name}{NAME_SEP_CHAR}{activity_set}'
            ).select_by_fields(
                selection_fields=activity_config.get('selection_fields'),
                exclusion_fields=activity_config.get('exclusion_fields'),
                assign_fields=activity_config.get('assign_fields'),
            )

            child_df.config = {**parent_config, **activity_config}
            child_df = child_df.assign(SourceName=child_df.full_name)

            if set(child_df.row) & assigned_rows:
                log.critical(
                    f"Some rows from {parent_df.full_name} assigned "
                    f"to multiple activity sets. This will lead to "
                    f"double-counting:"
                    f"\n{child_df.query(f'row in {list(set(child_df.row) & assigned_rows)}')}"
                )
                # raise ValueError('Some rows in multiple activity sets')

            assigned_rows.update(child_df.row)
            if not child_df.empty:
                child_df_list.append(child_df.drop(columns='row'))
            else:
                log.error(
                    f'Activity set {child_df.full_name} is empty. '
                    'Check activity set definition!'
                )

        if set(parent_df.row) - assigned_rows:
            log.warning(
                f'Some rows from {parent_df.full_name} not assigned '
                f'to an activity set. Is this intentional?'
            )
            unassigned = parent_df.query('row not in @assigned_rows')

        return child_df_list

    def load_prepare_attribution_source(
        self: FB,
        attribution_config: dict[str, Any] | None = None,
        download_sources_ok: bool = True,
    ) -> 'FlowBySector':

        if attribution_config is None:
            attribution_source = self.config['attribute']['attribution_source']
        else:
            attribution_source = attribution_config['attribution_source']

        if isinstance(attribution_source, str):
            name, config = attribution_source, {}
        else:
            ((name, config),) = attribution_source.items()

        # `attribute_on` may name activity columns, which prepare_fbs drops by
        # default. Keep them when they are about to be merged on, so an
        # attribution source can be matched per activity rather than only per
        # sector -- e.g. splitting a NIPA PCE line by that line's own rows of
        # the PCE bridge, instead of by the bridge summed over every line.
        attribute_on = (attribution_config or self.config).get('attribute_on') or []
        retain_nested_sets = bool(config.get('retain_nested_activity_sets'))
        retain_activity_columns = retain_nested_sets or any(
            col in ('ActivityProducedBy', 'ActivityConsumedBy') for col in attribute_on
        )

        if name in self.config['cache']:
            attribution_fbs = self.config['cache'][name].copy()
            attribution_fbs.config = {
                **{
                    k: attribution_fbs.config[k]
                    for k in attribution_fbs.config['method_config_keys']
                },
                **{
                    k: v
                    for k, v in self.config.items()
                    if k in self.config['method_config_keys']
                },
                **get_catalog_info(name),
                **config,
                'data_format': 'FBS',
            }
            attribution_fbs = attribution_fbs.prepare_fbs(
                download_sources_ok=download_sources_ok,
                retain_activity_columns=retain_activity_columns,
            )
        else:
            attribution_fbs = get_flowby_from_config(
                name=name,
                config={
                    **{
                        k: v
                        for k, v in self.config.items()
                        if k in self.config['method_config_keys']
                        or k == 'method_config_keys'
                    },
                    **get_catalog_info(name),
                    **config,
                },
                download_sources_ok=download_sources_ok,
            ).prepare_fbs(  # type: ignore[operator]
                download_sources_ok=download_sources_ok,
                retain_activity_columns=retain_activity_columns,
            )

        geoscale = config.get('geoscale') or self.config.get('geoscale')
        if geoscale is not None:
            attribution_fbs.config['geoscale'] = geoscale

        return attribution_fbs

    def split_by_nested_activity_sets(self: FB, nested: 'FlowBySector') -> FB:
        """Split attributed sector amounts by nested activity-set shares.

        Parent proportional attribution uses the nested source summed over
        sets, so each sector keeps its parent ``FlowAmount``. This pass
        writes parent-relative ``MetaSources`` and, for NEU, the nested
        fuel ``ActivityProducedBy``.
        """
        nested_source = str(getattr(nested, 'full_name', '') or '').split(
            NAME_SEP_CHAR, maxsplit=1
        )[0]
        # Plain DataFrame: _FlowBy subclass breaks pivot_table/dropna in the split.
        split = split_attributed_rows_by_nested_sets(
            pd.DataFrame(self),
            pd.DataFrame(nested),
            nested_source=nested_source,
            stamp_nested_activity=nested_source.startswith('UMD_GHGIA_T_3_15'),
        )
        out = self.__class__(
            split,
            full_name=self.full_name,
            config=self.config,
        )
        return out

    def harmonize_geoscale(
        self: 'FB', other: 'FlowBySector'
    ) -> 'tuple[Any, Any, _FlowBy, FlowBySector]':

        fb_geoscale = geo_scale.from_string(self.config['geoscale'])
        other_geoscale = geo_scale.from_string(other.config['geoscale'])

        log.info(
            f"Harmonizing {self.full_name} {self.config['geoscale']} data "
            f"with {other.full_name} {other.config['geoscale']} data"
        )

        fill_cols = self.config.get('fill_columns')
        if fill_cols and 'Location' in fill_cols:
            # Don't harmonize geoscales when updating Location
            pass
        elif other_geoscale < fb_geoscale:
            log.info(
                f'Aggregating {other.full_name} from {other_geoscale} to '
                f'{fb_geoscale}'
            )
            other = other.convert_fips_to_geoscale(fb_geoscale).aggregate_flowby()
        elif other_geoscale > fb_geoscale:
            log.info(
                f'{other.full_name} is {other_geoscale}, while '
                f'{self.full_name} is {fb_geoscale}, so attributing '
                f'{other_geoscale} to {fb_geoscale}'
            )
            self = self.assign(temp_location=self.Location).convert_fips_to_geoscale(
                other_geoscale, column='temp_location'
            )

        fb = self.add_primary_secondary_columns('Sector')
        other = other.add_primary_secondary_columns('Sector')

        # Schema filtering needs a real PrimarySector + SectorSourceName tag
        other = other[
            other['PrimarySector'].notna() & other['PrimarySectorSourceName'].notna()
        ]

        subset_cols = [
            'PrimarySector',
            'PrimarySectorSourceName',
            'Location',
            'FlowAmount',
            'Unit',
        ]
        groupby_cols = [
            'PrimarySector',
            'PrimarySectorSourceName',
            'Location',
            'Unit',
        ]
        attribution_cols = self.config.get('attribute_on')
        if attribution_cols is not None:
            subset_cols = subset_cols + attribution_cols
            groupby_cols = subset_cols + attribution_cols
        if fill_cols is not None:
            subset_cols = subset_cols + [fill_cols]
            groupby_cols = groupby_cols + [fill_cols]
        # ensure no duplicates
        subset_cols = list(set(subset_cols))
        groupby_cols = list(set(groupby_cols))

        other_aggregated = (
            other[subset_cols].groupby(groupby_cols).agg('sum').reset_index()
        )

        return fb_geoscale, other_geoscale, fb, other_aggregated  # type: ignore[return-value]

    def proportionally_attribute(
        self: 'FB', other: 'FlowBySector'  # flowbyactivity or flowbysector
    ) -> '_FlowBy':
        """
        This method takes flows from the calling FBA which are mapped to
        multiple sectors and attributes them to those sectors proportionally to
        flows from other (an FBS).
        """

        log.info(f'Attributing flows in {self.full_name} using ' f'{other.full_name}.')

        fb_geoscale, other_geoscale, fb, other = self.harmonize_geoscale(other)

        # attribute on sector columns
        if self.config.get('attribute_on') is None:
            groupby_cols = ['group_id']
            for rank in ['Primary', 'Secondary']:
                # skip over Secondary if not relevant
                if fb[f'{rank}Sector'].isna().all():
                    continue
                counted = fb.assign(
                    group_count=(
                        fb.groupby(groupby_cols)['group_id'].transform('count')
                    )
                )
                directly_attributed = counted.query('group_count == 1').drop(
                    columns='group_count'
                )
                needs_attribution = counted.query('group_count > 1').drop(
                    columns='group_count'
                )

                merge_left = [
                    f'{rank}Sector',
                    (
                        'temp_location'
                        if 'temp_location' in needs_attribution
                        else 'Location'
                    ),
                    f'{rank}SectorSourceName',
                ]
                merge_right = [
                    'PrimarySector',
                    'Location',
                    'PrimarySectorSourceName',
                ]

                merged = needs_attribution.merge(
                    other,
                    how='left',
                    left_on=merge_left,
                    right_on=merge_right,
                    suffixes=[None, '_other'],
                ).fillna({'FlowAmount_other': 0})

                # Unmatched peers (other==0) must not occupy the uniqueness
                # slot for a code that a matched schema peer also uses
                # (SectorSourceName distinguishes mixed BEA/NAICS peers).
                # Activity* distinguishes NAICS year-convert siblings that share
                # group_id and land on the same target sector with split
                # FlowAmounts (e.g. 322120 -> 322121/322122 both -> 32212);
                # without them, duplicated() keeps one slot and each sibling
                # receives full group_total.
                matched = merged['FlowAmount_other'] != 0
                denominator_flag = pd.Series(False, index=merged.index)
                if matched.any():
                    matched_rows = merged.loc[matched]
                    denominator_flag.loc[matched_rows.index] = ~matched_rows.duplicated(
                        subset=[
                            *groupby_cols,
                            f'{rank}Sector',
                            f'{rank}SectorSourceName',
                            'ActivityProducedBy',
                            'ActivityConsumedBy',
                        ]
                    )
                with_denominator = merged.assign(
                    denominator=(
                        merged.assign(
                            FlowAmount_other=(
                                merged.FlowAmount
                                * merged.FlowAmount_other
                                * denominator_flag
                            )
                        )
                        .groupby(groupby_cols)['FlowAmount_other']
                        .transform('sum')
                    )
                )

                non_zero_denominator = with_denominator.query('denominator != 0 ')
                unattributable = with_denominator.query('denominator == 0 ')

                if not unattributable.empty:
                    # implode the location data to shorten warning message
                    unatt_sub = unattributable.groupby(
                        [f"{rank}Sector"], dropna=False, as_index=False
                    ).agg({'Location': lambda x: ", ".join(x)})
                    vlog.warning(
                        f'Could not attribute activities in '
                        f'{unattributable.full_name} due to lack of flows in '
                        f'attribution source {other.full_name} for mapped '
                        f'{rank} sectors/Location '
                        f'{sorted(set(zip(unatt_sub[f"{rank}Sector"], unatt_sub.Location)))}. '
                        f'See validation_log for details.'
                    )
                    if other_geoscale.aggregation_level < 5:
                        vlog.warning(
                            'This can occur when combining datasets '
                            'at a sub-national level when activities '
                            'do not align for some locations.'
                        )
                        vlog.warning(
                            f'{other.full_name} is at geoscale '
                            f'{other_geoscale}. Is that correct?'
                        )
                    vlog.debug(
                        'Unattributed activities: \n {}'.format(
                            unattributable.drop(
                                columns=dq_fields
                                + [
                                    'LocationSystem',
                                    'PrimarySectorSourceName',
                                    'SectorSourceName',
                                    'FlowType',
                                    'ProducedBySectorType',
                                    'ConsumedBySectorType',
                                    'denominator',
                                    'Suppressed',
                                ],
                                errors='ignore',
                            ).to_string()
                        )
                    )
                # must include group_total in this formula as a weight for the specific case of
                # parent-incompleteChild data combined with requiring a sector year conversion
                proportionally_attributed = non_zero_denominator.assign(
                    FlowAmount=lambda x: (
                        x.group_total
                        * x.FlowAmount
                        * x.FlowAmount_other
                        / x.denominator
                    )
                )

            fb = pd.concat(  # type: ignore[assignment]
                [directly_attributed, proportionally_attributed], ignore_index=True
            )

        # else attribute on column specified in the FBS yaml
        else:
            attribute_cols: list[str] = self.config.get('attribute_on', [])

            log.info(f'Proportionally attributing on {attribute_cols}')
            left_on = attribute_cols + [
                'temp_location' if 'temp_location' in fb else 'Location'
            ]
            right_on = attribute_cols + ['Location']
            # if replacing df location with "other" location, drop location from merge columns
            if 'Location' in self.config.get('fill_columns', []):
                for r in (left_on, right_on):
                    r.remove('Location')
                # if merging state with county data, merge on first 2 digits of location column using
                # temporary "temp_location" col
                if (self.config['geoscale'] == 'state') & (
                    other.config['geoscale'] == 'county'
                ):
                    fb['temp_location'] = fb['Location'].str[:2]
                    other['temp_location'] = other['Location'].str[:2]
                    for r in (left_on, right_on):
                        r.append('temp_location')

            merged = fb.merge(
                other,
                how='left',
                left_on=left_on,
                right_on=right_on,
                suffixes=[None, '_other'],
            ).fillna({'FlowAmount_other': 0})

            merged_with_denominator = merged.assign(
                denominator=(
                    merged.groupby('group_id')['FlowAmount_other'].transform('sum')
                )
            )

            non_zero_denominator = merged_with_denominator.query('denominator != 0 ')
            unattributable = merged_with_denominator.query('denominator == 0 ')

            if not unattributable.empty:
                vlog.warning(
                    'Could not attribute activities in %s due to lack of '
                    'flows in attribution source %s for %s. '
                    'See validation_log for details.',
                    unattributable.full_name,
                    other.full_name,
                    sorted(
                        set(
                            zip(
                                unattributable.SectorProducedBy.fillna('N/A'),
                                unattributable.SectorConsumedBy.fillna('N/A'),
                                unattributable.Location,
                            )
                        )
                    ),
                )
                vlog.debug(
                    'Unattributed activities: \n {}'.format(
                        unattributable.drop(
                            columns=dq_fields
                            + [
                                'LocationSystem',
                                'SectorSourceName',
                                'FlowType',
                                'ProducedBySectorType',
                                'ConsumedBySectorType',
                                'denominator',
                                'Suppressed',
                            ],
                            errors='ignore',
                        ).to_string()
                    )
                )
            fb = non_zero_denominator.assign(
                FlowAmount=lambda x: (x.FlowAmount * x.FlowAmount_other / x.denominator)
            )
        # if the fbs method yamls specifies that a column from in the
        # primary data source should be replaced with data from the
        # attribution source, fill here
        fill_col = self.config.get('fill_columns')
        if fill_col is not None:
            log.info(
                f'Replacing {fill_col} values in primary data source '
                f'with those from attribution source.'
            )
            fb[fill_col] = fb[f'{fill_col}_other']

        # drop rows where 'FlowAmount_other' is 0 because the primary
        # activities are not attributed to those sectors. The values are 0
        # because the primary activities are initially assigned to all
        # possible sectors and there is no data for those sectors in the
        # attribution data set. We want to drop those rows here because
        # otherwise if the data is further attributed (such as multiplied),
        # it could appear that data is dropped elsewhere when the dataset is
        # checked for null values
        fb = fb[fb['FlowAmount_other'] != 0].reset_index(drop=True)

        return (
            fb.drop(
                columns=[
                    'PrimarySector',
                    'SecondarySector',
                    'PrimarySectorSourceName',
                    'SecondarySectorSourceName',
                    'temp_location',
                    'denominator',
                ],
                errors='ignore',
            )
            .drop(fb.filter(regex='_other').columns, axis=1)
            .reset_index(drop=True)
        )

    def multiplication_attribution(self: 'FB', other: 'FlowBySector') -> '_FlowBy':
        """
        This method takes flows from the calling FBA which are mapped to
        multiple sectors and multiplies them by flows from other (an FBS).
        """
        # determine units in each dataset
        self_units = self['Unit'].drop_duplicates().tolist()
        other_units = other['Unit'].drop_duplicates().tolist()

        log.info(
            f'Multiplying flows in {self.full_name} {self_units} by'
            f' {other.full_name} {other_units}'
        )
        fb_geoscale, other_geoscale, fb, other = self.harmonize_geoscale(other)

        if self.config.get('attribute_on') is not None:
            left_merge = self.config['attribute_on']
            right_merge = self.config['attribute_on']
        else:
            left_merge = [
                'PrimarySector',
                'temp_location' if 'temp_location' in fb else 'Location',
                'PrimarySectorSourceName',
            ]
            right_merge = [
                'PrimarySector',
                'Location',
                'PrimarySectorSourceName',
            ]

        # multiply using each dfs primary sector col
        merged = fb.merge(
            other,
            how='left',
            left_on=left_merge,
            right_on=right_merge,
            suffixes=[None, '_other'],
        ).fillna({'FlowAmount_other': 0})

        fill_col = self.config.get('fill_columns')
        if fill_col is not None:
            log.info(
                f'Replacing {fill_col} values in primary data source '
                f'with those from attribution source.'
            )
            merged[fill_col] = merged[f'{fill_col}_other']

        fb = merged.assign(
            FlowAmount=lambda x: (x.FlowAmount * x.FlowAmount_other)
        ).drop(
            columns=[
                'PrimarySector_other',
                'Location_other',
                'FlowAmount_other',
                'denominator',
            ],
            errors='ignore',
        )

        # determine if any flows are lost because multiplied by 0
        fb_null = fb[fb['FlowAmount'] == 0]
        if len(fb_null) > 0:
            # implode the location data to shorten warning message
            fb_null = fb_null.groupby(  # type: ignore[assignment]
                ['ActivityProducedBy', 'ActivityConsumedBy'],
                dropna=False,
                as_index=False,
            ).agg({'Location': lambda x: ", ".join(x)})
            log.warning(
                'FlowAmounts in %s are reset to 0 due to lack of '
                'flows in attribution source %s for '
                'ActivityProducedBy/ActivityConsumedBy/Location: %s',
                fb.full_name,
                other.full_name,
                set(
                    zip(
                        fb_null.ActivityProducedBy,
                        fb_null.ActivityConsumedBy,
                        fb_null.Location,
                    )
                ),
            )

            fb = fb[fb['FlowAmount'] != 0].reset_index(drop=True)

        # set new units, incorporating a check that units are correctly
        # converted
        rate = None
        non_rate_col: str | None = None
        if fb['Unit'].str.contains('/').all():
            rate = 'Unit'
            non_rate_col = 'Unit_other'
        elif fb['Unit_other'].str.contains('/').all():
            rate = 'Unit_other'
            non_rate_col = 'Unit'
        if rate is not None and non_rate_col is not None:
            fb['Denominator'] = fb[rate].str.split("/").str[1]
            fb[rate] = fb[rate].str.split("/").str[0]
            if fb[non_rate_col].equals(fb['Denominator']) is False:
                log.warning('Check units being multiplied')
            else:
                log.info(f"Units reset to" f" {fb[rate].drop_duplicates().tolist()}")
                fb['Unit'] = fb[rate]  # updates when Unit_other is rate

        return (
            fb.drop(
                columns=[
                    'PrimarySector',
                    'SecondarySector',
                    'PrimarySectorSourceName',
                    'SecondarySectorSourceName',
                    'temp_location',
                    'group_total',
                    'Denominator',
                ],
                errors='ignore',
            )
            .drop(fb.filter(regex='_other').columns, axis=1)
            .reset_index(drop=True)
        )

    def division_attribution(self: 'FB', other: 'FlowBySector') -> '_FlowBy':
        """
        This method takes flows from the calling FBA which are mapped to
        multiple sectors and divides them by flows from other (an FBS).
        """

        # determine units in each dataset
        self_units = self['Unit'].drop_duplicates().tolist()
        other_units = other['Unit'].drop_duplicates().tolist()

        log.info(
            f'Dividing flows in {self.full_name} {self_units} by'
            f' {other.full_name} {other_units}'
        )
        fb_geoscale, other_geoscale, fb, other = self.harmonize_geoscale(other)

        # divide using each dfs primary sector col
        merged = fb.merge(
            other,
            how='left',
            left_on=[
                'PrimarySector',
                'temp_location' if 'temp_location' in fb else 'Location',
                'PrimarySectorSourceName',
            ],
            right_on=[
                'PrimarySector',
                'Location',
                'PrimarySectorSourceName',
            ],
            suffixes=[None, '_other'],
        ).fillna({'FlowAmount_other': 0})

        fb = merged.assign(
            FlowAmount=lambda x: (x.FlowAmount / x.FlowAmount_other)
        ).drop(
            columns=[
                'PrimarySector_other',
                'Location_other',
                'FlowAmount_other',
                'denominator',
            ],
            errors='ignore',
        )

        # determine if any flows are lost because multiplied by 0
        fb_null = fb[fb['FlowAmount'] == 0]
        if len(fb_null) > 0:
            log.warning(
                'FlowAmounts in %s are reset to 0 due to lack of '
                'flows in attribution source %s for '
                'ActivityProducedBy/ActivityConsumedBy/Location: %s',
                fb.full_name,
                other.full_name,
                set(
                    zip(
                        fb_null.ActivityProducedBy,
                        fb_null.ActivityConsumedBy,
                        fb_null.Location,
                    )
                ),
            )

        # set new units
        fb['Unit'] = fb['Unit'] + '/' + fb['Unit_other']

        return fb.drop(
            columns=[
                'PrimarySector',
                'SecondarySector',
                'PrimarySectorSourceName',
                'SecondarySectorSourceName',
                'temp_location',
            ],
            errors='ignore',
        ).reset_index(drop=True)

    def equally_attribute(self: 'FB') -> 'FB':
        """
        Attribute flows mapped to multiple industries equally across those
        industries, walking each schema's hierarchy from coarsest to finest
        (see ``SECTOR_HIERARCHY_ORDER``).

        An activity mapped to several industries starts with one FlowAmount.
        That amount is divided equally across distinct coarsest-level parents,
        then again across children at the next level, and so on.

        Example (NAICS 2017, target NAICS_6): activity A has FlowAmount 12 and
        maps to 111110, 111120, and 213111. NAICS_2 parents are ``11`` and
        ``21``, so each family gets 6. Under ``11``, two 6-digit children split
        that 6 into 3 each. Result: 111110=3, 111120=3, 213111=6.

        When one group mixes schemas, coarsest peers are the union of
        per-schema parents, qualified by SectorSourceName so BEA Sector ``11``
        and NAICS_2 ``11`` stay distinct. Two mapped rows both coded ``11``
        (one NAICS, one BEA), each carrying 12 before the split, become 6 and
        6 (sum 12). Collapsing those peers would leave each row at 12 (sum 24).

        Attribution uses the primary sector first (see
        add_primary_secondary_columns). If needed, amounts are subdivided
        again on the secondary sector.
        """
        hierarchy_key = map_target_sectors_to_less_aggregated_sectors(
            self.config['industry_spec'], self.config['target_schema_year']
        )
        hierarchy_cols = [c for c in hierarchy_key.columns if c.startswith('_hier_')]
        depth = len(hierarchy_cols)

        fba = self.add_primary_secondary_columns('Sector')

        # Joint pool per flow group — do not partition by SectorSourceName.
        groupby_cols = ['group_id', 'Location']
        for rank in ['Primary', 'Secondary']:
            if fba[f'{rank}Sector'].isna().all():
                groupby_cols.append(f'{rank}Sector')
                continue

            # Rename hierarchy SectorSourceName so the merge does not suffix the
            # FBA's SectorSourceName into _x/_y (then lose it on drop).
            hierarchy_for_merge = hierarchy_key.rename(
                columns={'SectorSourceName': '_hier_sector_source_name'}
            )
            fba = fba.merge(
                hierarchy_for_merge,
                how='left',
                left_on=[f'{rank}Sector', f'{rank}SectorSourceName'],
                right_on=['target_sector', '_hier_sector_source_name'],
            )
            # Qualify hierarchy nodes by schema so identical code strings in
            # different schemas are not treated as the same peer. Leave NaN
            # (levels finer than the target) unqualified so missing levels do
            # not inflate peer counts across schemas.
            for n in range(depth):
                col = f'_hier_{n}'
                fba[col] = fba[col].astype(object)
                mask = fba[col].notna()
                fba.loc[mask, col] = (
                    fba.loc[mask, f'{rank}SectorSourceName'].astype(str)
                    + '\0'
                    + fba.loc[mask, col].astype(str)
                )
            fba = fba.assign(
                **{
                    f'_unique_hier_{n}_by_group': lambda x, i=n: (
                        x.groupby(
                            (
                                groupby_cols
                                if i == 0
                                else [
                                    *groupby_cols,
                                    *[f'_hier_{j}' for j in range(i)],
                                ]
                            ),
                            dropna=False,
                        )[[f'_hier_{i}']].transform('nunique', dropna=False)
                    )
                    for n in range(depth)
                },
                FlowAmount=lambda x: reduce(
                    lambda a, b: a / b,
                    [
                        x.FlowAmount,
                        *[
                            x[f'_unique_hier_{n}_by_group'].fillna(1).replace(0, 1)
                            for n in range(depth)
                        ],
                    ],
                ),
            )
            fba = fba.drop(
                columns=[
                    c
                    for c in [
                        'target_sector',
                        '_hier_sector_source_name',
                        *hierarchy_cols,
                    ]
                    if c in fba.columns
                ],
                errors='ignore',
            )
            if f'{rank}SectorSourceName' not in groupby_cols:
                groupby_cols.append(f'{rank}SectorSourceName')
            groupby_cols.append(f'{rank}Sector')

        # must include group_total in this formula as a weight for the specific case of
        # parent-incompleteChild data combined with requiring a sector year conversion
        split_sum = fba.groupby('group_id')['FlowAmount'].transform('sum')
        fba = fba.assign(
            FlowAmount=lambda x: np.where(
                split_sum != 0,
                x.group_total * x.FlowAmount / split_sum,
                x.FlowAmount,
            )
        )

        return fba.drop(
            columns=[
                'PrimarySector',
                'SecondarySector',
                'PrimarySectorSourceName',
                'SecondarySectorSourceName',
                *[f'_unique_hier_{n}_by_group' for n in range(depth)],
            ],
            errors='ignore',
        )

    def assign_temporal_correlation(
        self: FB, target_year: int | None = None, **_kwargs: Any
    ) -> FB:

        fbs = self.copy()
        if not target_year:
            match = re.search(r"\d{4}", fbs.full_name)
            assert match is not None
            target_year = int(match.group())
        if 'TemporalCorrelation' not in fbs:
            fbs['TemporalCorrelation'] = 1
        fbs = esupy.dqi.adjust_dqi_scores(
            fbs, abs(fbs['Year'] - target_year), 'TemporalCorrelation'
        )
        fbs['Year'] = target_year
        return fbs

    def assign_geographic_correlation(
        self: FB,
        target_geoscale: str | None = None,
        fbs_method_name: str | None = None,
        **_kwargs: Any,
    ) -> FB:

        fbs = self.copy()

        # if target_geoscale not assigned, pull target from FBS name
        if not target_geoscale:
            try:
                # function to extract target geoscale from fbs name
                def extract_target_geoscale(text: str) -> str | None:
                    # Match "national," "state," or "county" (case-insensitive)
                    if re.search(r"_national_", text, re.IGNORECASE):
                        return "national"
                    elif re.search(r"_state_", text, re.IGNORECASE):
                        return "state"
                    elif re.search(r"_county_", text, re.IGNORECASE):
                        return "county"
                    return None

                # if target geoscale not defined, first try pulling from config, else pull from method name
                target_geoscale = self.config.get('target_geoscale') or (
                    extract_target_geoscale(fbs_method_name)
                    if fbs_method_name
                    else None
                )
                if target_geoscale is None:
                    # if there isn't a target geoscale or method name, return FBS without appending geo correlation
                    return self
            except TypeError:
                return self

        log.info(
            f"Assigning geographical correlation data quality score for {self.full_name}"
        )

        # if all Geo Corr scores in the FBS are 0, drop the column and reassign values
        if (
            'GeographicalCorrelation' in fbs
            and (fbs['GeographicalCorrelation'] == 0).all()
        ):
            fbs = fbs.drop(columns=['GeographicalCorrelation'])

        # if Geo Corr column is missing from the df or if all Geo Corr column is all 0s, add score based on geo
        if 'GeographicalCorrelation' not in fbs:
            if fbs.empty:
                return fbs
            location_system = fbs['LocationSystem'].iloc[0]
            if location_system == 'Census_Region':
                fbs = fbs.assign(GeographicalCorrelation=4)
            elif location_system == 'Census_Division':
                fbs = fbs.assign(GeographicalCorrelation=3)
            else:
                # assign geo corr score by FIPS year
                try:
                    loc_match = re.search(r"\d{4}", location_system)
                    assert loc_match is not None
                    fips = geo_get_all_fips(int(loc_match.group())).rename(  # type: ignore[arg-type]
                        columns={
                            'FIPS': 'Location',
                            'FIPS_Scale': 'GeographicalCorrelation',
                        }
                    )
                # if FIPS year not defined, assume default year of 2015
                except (AttributeError, AssertionError):
                    fips = geo_get_all_fips().rename(
                        columns={
                            'FIPS': 'Location',
                            'FIPS_Scale': 'GeographicalCorrelation',
                        }
                    )
                fbs = fbs.merge(fips[['Location', 'GeographicalCorrelation']])
        fbs['GeographicalCorrelation'] = fbs['GeographicalCorrelation'].astype(int)
        fbs['GeographicalCorrelation'] = (
            fbs['GeographicalCorrelation'] - fips_number_key[target_geoscale]
        )
        fbs = esupy.dqi.adjust_dqi_scores(
            fbs, fbs['GeographicalCorrelation'], 'GeographicalCorrelation'
        )
        return fbs

    def add_primary_secondary_columns(
        self: FB, col_type: Literal['Activity', 'Sector']
    ) -> FB:
        '''
        This function adds to the calling dataframe 'Primary...' and
        'Secondary...' columns (where ... is specified by col_type, as either
        'Activity' or 'Sector') based on the '...ProducedBy' and
        '...ConsumedBy' columns, and logic based on the type of flow. The
        original dataset is returned unchanged if it lacks '...ProducedBy'
        or '...ConsumedBy' columns.

        If the flow type is TECHNOSPHERE_FLOW, the primary sector or activity
        is ...ConsumedBy. Otherwise, it is ...ProducedBy unless only
        ...ConsumedBy is given, or if both are given and ...ProducedBy
        is one of 22, 221, 2213, 22131, or 221310 AND ...ConsumedBy is one
        of F010, F0100, or F01000.

        In all cases, the secondary sector or activity is the other one if both
        are given. In many cases, only one of ...ProducedBy or ...ConsumedBy
        is given, and therefore Secondary... is null.

        :param col_type: str, one of 'Activity' or 'Sector', specifies whether
            primary and secondary activities or primary and secondary sectors
            should be added.
        :return: FlowBy dataset, with 'Primary...' and 'Secondary...'
            columns added, if possible; otherwise, the unmodified caling FlowBy
            dataset.
        '''

        if f'{col_type}ProducedBy' not in self or f'{col_type}ConsumedBy' not in self:
            log.error(
                f'Cannot add Primary{col_type} or Secondary{col_type} '
                f'columns, since {col_type}ProducedBy and/or '
                f'{col_type}ConsumedBy columns are missing.'
            )
            return self

        else:
            if 'primary_action_type' in self.config:
                primary_action_type = self.config['primary_action_type']
                secondary_action_type = (
                    'Consumed' if primary_action_type == 'Produced' else 'Produced'
                )

                fb = self.assign(
                    **{
                        f'Primary{col_type}': self[
                            f'{col_type}{primary_action_type}By'
                        ],
                        f'Secondary{col_type}': self[
                            f'{col_type}{secondary_action_type}By'
                        ],
                    }
                )
                if col_type == 'Sector':
                    fb = fb.assign(
                        PrimarySectorSourceName=self['SectorSourceName'],
                        SecondarySectorSourceName=self['SectorSourceName'],
                    )

            else:
                fb = self.assign(
                    **{
                        f'Primary{col_type}': self[f'{col_type}ProducedBy'].mask(
                            (
                                (self.FlowType == 'TECHNOSPHERE_FLOW')
                                | (self[f'{col_type}ProducedBy'].isna())
                                | (
                                    self[f'{col_type}ProducedBy'].isin(
                                        ['22', '221', '2213', '22131', '221310']
                                    )
                                    & self[f'{col_type}ConsumedBy'].isin(
                                        ['F010', 'F0100', 'F01000']
                                    )
                                )
                            )
                            & self[f'{col_type}ConsumedBy'].notna(),
                            self[f'{col_type}ConsumedBy'],
                        )
                    }
                )

                # Secondary is the other of ProducedBy/ConsumedBy. Vectorized
                # so an empty frame (matching miss) does not raise: pandas
                # apply(axis='columns') on 0 rows returns a DataFrame, and
                # assign then errors with "Cannot set a DataFrame with
                # multiple columns to the single column SecondarySector".
                fb = fb.assign(
                    **{
                        f'Secondary{col_type}': fb[f'{col_type}ConsumedBy'].where(
                            fb[f'Primary{col_type}'].eq(fb[f'{col_type}ProducedBy']),
                            fb[f'{col_type}ProducedBy'],
                        )
                    }
                )
                if col_type == 'Sector':
                    fb = fb.assign(
                        PrimarySectorSourceName=self['SectorSourceName'],
                        SecondarySectorSourceName=self['SectorSourceName'],
                    )

            return fb

    def add_full_name(self: FB, full_name: str) -> FB:
        fb = self.copy()
        fb.full_name = full_name
        return fb

    def to_parquet(  # type: ignore[override]
        self: FB, *args: Any, **kwargs: Any
    ) -> None:
        pd.DataFrame(self).to_parquet(*args, **kwargs)
        # ^^^ For some reason, the extra features of a FlowBy stop the
        #     to_parquet method inherited from DatFrame from working, so this
        #     casts the data back to plain DataFrame to write to a parquet.

    def astype(self: FB, *args: Any, **kwargs: Any) -> FB:  # type: ignore[misc]
        '''
        Overrides DataFrame.astype(). Necessary only for pandas >= 1.5.0.
        With this update, DataFrame.astype() calls the constructor method
        of the calling dataframe. The FlowBy constructor 1) calls .astype() and
        2) adds missing FlowBy columns. Consequently, when it's called in the
        middle of DataFrame.astype() it creates an infinite loop. When the
        infinite loop is fixed elsewhere, a problem still exists because of
        missing columns being added (the data submitted to the constructor by
        DataFrame.astype() don't have column names, so a bunch of empty columns
        are added on the end and then .astype() can't assign data types and add
        column names back properly). This function fixes the problem by making
        it so DataFrame.astype() is not called by a FlowBy dataframe, but
        instead by a plain pd.DataFrame.
        '''
        metadata = {
            attribute: self.__getattr__(attribute) for attribute in self._metadata
        }
        df = pd.DataFrame(self).astype(*args, **kwargs)
        fb = type(self)(
            df, convert_df_to_flowby=True, add_missing_columns=False, **metadata  # type: ignore[arg-type]
        )

        return fb


"""
The three classes extending pd.Series, together with the _constructor...
methods of each class, are required for allowing pandas methods called on
objects of these classes to return objects of these classes, as desired.

For more information, see
https://pandas.pydata.org/docs/development/extending.html
"""


_NESTED_SET_MIN_PREFIX = 3


def _nested_source_retains_sets(step_config: dict[str, Any]) -> bool:
    """True when the nested attribution source opts into set retention."""
    attribution_source = step_config.get('attribution_source')
    if not isinstance(attribution_source, dict) or not attribution_source:
        return False
    nested_config = next(iter(attribution_source.values()))
    return bool(
        isinstance(nested_config, dict)
        and nested_config.get('retain_nested_activity_sets')
    )


def _nested_set_name(meta: str, nested_source: str) -> str:
    prefix = f'{nested_source}{NAME_SEP_CHAR}'
    text = str(meta)
    if text.startswith(prefix):
        return text[len(prefix) :]
    return text.rsplit(NAME_SEP_CHAR, maxsplit=1)[-1]


def _baked_parent_meta(parent_meta: str, nested_set: str) -> str:
    """Parent-relative MetaSources: NEU drops ``.emissions``; soils append."""
    parent = str(parent_meta)
    emissions = f'{NAME_SEP_CHAR}emissions'
    if parent.endswith(emissions):
        return parent[: -len('emissions')] + nested_set
    return f'{parent}{NAME_SEP_CHAR}{nested_set}'


def _sector_column(df: pd.DataFrame) -> str:
    if 'SectorProducedBy' in df.columns and df['SectorProducedBy'].notna().any():
        return 'SectorProducedBy'
    return 'SectorConsumedBy'


def _amount_table(rows: pd.DataFrame, sector_col: str, columns: str) -> pd.DataFrame:
    table = rows.pivot_table(
        index=sector_col,
        columns=columns,
        values='FlowAmount',
        aggfunc='sum',
        fill_value=0.0,
        observed=True,
    )
    table.index = table.index.astype(str)
    return table[table.sum(axis=1) > 0]


def _nested_prefix_rollups(table: pd.DataFrame) -> dict[str, pd.Series]:
    """Sum nested amounts for every NAICS prefix of each sector index row."""
    rollups: dict[str, pd.Series] = {}
    min_p = _NESTED_SET_MIN_PREFIX
    for idx, row in table.iterrows():
        sector_key = str(idx)
        for length in range(min_p, len(sector_key) + 1):
            prefix = sector_key[:length]
            if prefix in rollups:
                rollups[prefix] += row
            else:
                rollups[prefix] = row.copy()
    return rollups


def _mix_for_sector(
    sector: str,
    table: pd.DataFrame,
    *,
    national: pd.Series | None = None,
    prefix_rollups: dict[str, pd.Series] | None = None,
) -> pd.Series:
    """Sector mix, else longest NAICS prefix (>= 3), else national mix."""
    if sector in table.index:
        row = table.loc[sector]
        if isinstance(row, pd.DataFrame):
            row = row.sum()
        total = float(row.sum())
        if total > 0:
            return row / total
    rollups = (
        prefix_rollups if prefix_rollups is not None else _nested_prefix_rollups(table)
    )
    for length in range(len(sector) - 1, _NESTED_SET_MIN_PREFIX - 1, -1):
        prefix = sector[:length]
        if prefix in rollups:
            total_row = rollups[prefix]
            total = float(total_row.sum())
            if total > 0:
                return total_row / total
    if national is not None:
        return national
    total_row = table.sum(axis=0)
    total = float(total_row.sum())
    if total <= 0:
        raise ValueError('Nested attribution source has no positive mix')
    return total_row / total


def split_attributed_rows_by_nested_sets(
    attributed: pd.DataFrame,
    nested: pd.DataFrame,
    *,
    nested_source: str,
    stamp_nested_activity: bool,
) -> pd.DataFrame:
    """Split each attributed row by that sector's nested activity-set shares.

    Sector totals stay equal to the parent attributed amounts. Nested set
    identity is ``MetaSources = {nested_source}.{activity_set}``.
    """
    if attributed.empty:
        return attributed
    if nested.empty or 'MetaSources' not in nested.columns:
        raise ValueError(
            f'{nested_source}: nested attribution source has no MetaSources'
        )

    sector_col = _sector_column(attributed)
    nested_sector = _sector_column(nested)
    nested_sets = nested['MetaSources'].map(
        lambda meta: _nested_set_name(str(meta), nested_source)
    )
    nested_work = nested.assign(_nested_set=nested_sets)
    set_table = _amount_table(nested_work, nested_sector, '_nested_set')
    if set_table.empty:
        raise ValueError(f'{nested_source}: nested attribution source is empty')

    total_nested = float(set_table.sum().sum())
    if total_nested <= 0:
        raise ValueError('Nested attribution source has no positive mix')
    national_set_mix = set_table.sum() / total_nested
    set_prefix_rollups = _nested_prefix_rollups(set_table)
    sectors = attributed[sector_col].astype(str).unique()
    set_mix_by_sector = {
        str(sector): _mix_for_sector(
            str(sector),
            set_table,
            national=national_set_mix,
            prefix_rollups=set_prefix_rollups,
        )
        for sector in sectors
    }

    activity_tables: dict[str, pd.DataFrame] = {}
    activity_mix_by_sector: dict[tuple[str, str], pd.Series] = {}
    activity_mix_context: dict[str, tuple[pd.Series | None, dict[str, pd.Series]]] = {}
    if stamp_nested_activity and 'ActivityProducedBy' in nested.columns:
        for set_name in set_table.columns:
            set_key = str(set_name)
            set_rows = nested_work[nested_sets == set_name]
            activity_table = _amount_table(
                set_rows, nested_sector, 'ActivityProducedBy'
            )
            activity_tables[set_key] = activity_table
            if activity_table.empty:
                continue
            total_activity = float(activity_table.sum().sum())
            national_activity = (
                activity_table.sum() / total_activity if total_activity > 0 else None
            )
            activity_mix_context[set_key] = (
                national_activity,
                _nested_prefix_rollups(activity_table),
            )

    new_rows: list[dict[str, Any]] = []
    for record in attributed.to_dict('records'):
        base = cast(dict[str, Any], record)
        sector = str(base[sector_col])
        parent_meta = str(base['MetaSources'])
        parent_amount = float(base['FlowAmount'])
        set_mix = set_mix_by_sector[sector]
        for nested_set, set_share in set_mix.items():
            share = float(set_share)
            if share <= 0:
                continue
            set_amount = parent_amount * share
            set_key = str(nested_set)
            activity_mix: pd.Series | None = None
            if stamp_nested_activity and set_key in activity_mix_context:
                activity_table = activity_tables[set_key]
                cache_key = (sector, set_key)
                if cache_key not in activity_mix_by_sector:
                    national_activity, activity_rollups = activity_mix_context[set_key]
                    activity_mix_by_sector[cache_key] = _mix_for_sector(
                        sector,
                        activity_table,
                        national=national_activity,
                        prefix_rollups=activity_rollups,
                    )
                activity_mix = activity_mix_by_sector[cache_key]
            if activity_mix is None:
                out = dict(base)
                out['MetaSources'] = _baked_parent_meta(parent_meta, set_key)
                out['FlowAmount'] = set_amount
                new_rows.append(out)
                continue
            for activity, activity_share in activity_mix.items():
                a_share = float(activity_share)
                if a_share <= 0:
                    continue
                out = dict(base)
                out['MetaSources'] = _baked_parent_meta(parent_meta, set_key)
                out['ActivityProducedBy'] = activity
                out['FlowAmount'] = set_amount * a_share
                new_rows.append(out)

    if not new_rows:
        return attributed.iloc[0:0].copy()
    return pd.DataFrame(new_rows).reset_index(drop=True)


class _FlowBySeries(pd.Series):
    _metadata = [*_FlowBy()._metadata]

    @property
    def _constructor(self) -> type['_FlowBySeries']:
        return _FlowBySeries

    @property
    def _constructor_expanddim(self) -> type['_FlowBy']:
        return _FlowBy
