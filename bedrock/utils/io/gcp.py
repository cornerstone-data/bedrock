import functools
import io
import logging
import os
import posixpath
import re
import ssl
import typing as ta
import uuid

import google.auth
import google.auth.credentials
import google.cloud.storage
import googleapiclient
import googleapiclient.discovery
import pandas as pd
import tenacity
from google.cloud.storage.blob import Blob
from googleapiclient.errors import HttpError
from googleapiclient.http import MediaFileUpload, MediaIoBaseDownload

from bedrock.utils.io.gcp_paths import (
    GCS_EXTRACT_INPUT_DIR,
    gcs_extract_input_sub_bucket_from_kwargs,
)
from bedrock.utils.io.local_extract_input_data import load_local_extract_input_dir

logger = logging.getLogger(__name__)

GCS_CORNERSTONE = "gs://cornerstone-default"


def download_extract_input_from_gcs_if_not_exists(
    kwargs: ta.Mapping[str, ta.Any],
    *,
    local_dir: str | None = None,
    object_name: str | None = None,
    sub_bucket: str | None = None,
) -> str:
    """
    Download one raw extract-input file from GCS under
    ``gcs_extract_input_sub_bucket_from_kwargs`` unless ``sub_bucket`` is set
    (``…/{source}/`` or ``…/{source}/{year}/`` when ``year`` is in kwargs).

    Parameters
    ----------
    kwargs
        Must include ``source`` and ``url`` (unless ``object_name`` is set).
        ``year`` is passed through to the path prefix when present.
    local_dir
        Directory for the local copy. Default: ``bedrock/extract/input_data`` with the same
        path under ``input-data/`` on GCS.
    object_name
        GCS object file name. Default: ``os.path.basename(url)``.
    sub_bucket
        Override path prefix; default is ``gcs_extract_input_sub_bucket_from_kwargs(kwargs)``.
    """
    bucket = (
        sub_bucket
        if sub_bucket is not None
        else gcs_extract_input_sub_bucket_from_kwargs(kwargs)
    )
    if local_dir is None:
        local_dir = load_local_extract_input_dir(kwargs)
    if object_name is None:
        object_name = os.path.basename(str(kwargs.get("url", "")))
    pth = os.path.join(local_dir, object_name)
    download_gcs_file_if_not_exists(name=object_name, sub_bucket=bucket, pth=pth)
    return pth


def download_gcs_file_if_not_exists(name: str, sub_bucket: str, pth: str) -> None:
    """
    Download a file from Google Cloud Storage (GCS) if it does not already exist
    locally. This will also download any associated metadata files (e.g.,
    _metadta.json) or log files.

    Parameters
    ----------
    name : str
        Target file name with extension, can optionally include version and hash
    sub_bucket : str
        Subdirectory within the GCS bucket.
    pth : str
        Local file path where the file should be saved, including extension.
    """

    parent = os.path.dirname(pth)
    os.makedirs(parent, exist_ok=True)
    norm_bucket = sub_bucket.strip("/").replace("\\", "/")
    extract_prefix = GCS_EXTRACT_INPUT_DIR.strip("/")
    if norm_bucket == extract_prefix or norm_bucket.startswith(extract_prefix + "/"):
        if not os.path.exists(pth):
            try:
                download_gcs_file(name, norm_bucket, pth)
            except Exception:
                pass
            # Download metadata from this GCS prefix when they exist
            prefix = norm_bucket + "/"
            gcs_bucket = __storage_client().bucket("cornerstone-default")
            for blob in gcs_bucket.list_blobs(prefix=prefix):
                if not blob.name.startswith(prefix):
                    continue
                rel = blob.name[len(prefix) :]
                if not rel or rel.endswith("/") or "metadata" not in rel.lower():
                    continue
                dest = os.path.join(parent, *rel.split("/"))
                if os.path.exists(dest):
                    continue
                os.makedirs(os.path.dirname(dest), exist_ok=True)
                try:
                    download_gcs_file(rel, norm_bucket, dest)
                except Exception:
                    pass
        return

    if os.path.exists(pth):
        return
    candidates = get_most_recent_from_bucket(name, sub_bucket)
    if not candidates:
        logger.info(
            "GCS artifact not found for %s in gs://cornerstone-default/%s (no matching version/hash); local dest: %s",
            name,
            sub_bucket,
            pth,
        )
        return
    for n in candidates:
        download_gcs_file(n, sub_bucket, pth)


def load_from_gcs(
    name: str,
    sub_bucket: str,
    local_dir: str,
    loader: ta.Callable[[str], pd.DataFrame],
    overwrite: bool = False,
) -> pd.DataFrame:
    """
    Download a file from GCS and load it into a DataFrame using a custom loader.

    Parameters
    ----------
    name : str
        Target file name with extension, can optionally include version and hash
    sub_bucket : str
        Subdirectory within the GCS bucket.
    local_dir : str
        Local directory to store the downloaded file.
    loader : Callable[[str], pandas.DataFrame]
        Function that takes a file path and returns a DataFrame.
    overwrite : bool, optional
        If True, forces re-download even if the file exists locally. Default is False.

    Returns
    -------
    pandas.DataFrame
        DataFrame loaded from the downloaded file.

    """
    pth = os.path.join(local_dir, name)
    if overwrite:
        [
            download_gcs_file(n, sub_bucket, pth)
            for n in get_most_recent_from_bucket(name, sub_bucket)
        ]
    else:
        download_gcs_file_if_not_exists(name, sub_bucket, pth)
    return loader(pth)


@tenacity.retry(
    stop=tenacity.stop_after_attempt(3),
    wait=tenacity.wait_fixed(2),
    # during CI we are intermittently getting...
    # ssl.SSLEOFError: EOF occurred in violation of protocol (_ssl.c:2427)
    # unclear why, but perhaps retries will help
    retry=tenacity.retry_if_exception_type(ssl.SSLEOFError),
)
def download_gcs_file(name: str, sub_bucket: str, pth: str) -> None:
    """
    Download a file from GCS to a local path with retry logic.

    Parameters
    ----------
    name : str
        Name of the file in GCS.
    sub_bucket : str
        Subdirectory within the GCS bucket.
    pth : str
        Local file path where the file should be saved.

    Notes
    -----
    Retries up to 3 times in case of SSL errors.
    """
    client = __storage_client()
    gs_url = posixpath.join(GCS_CORNERSTONE, sub_bucket, name)

    logger.debug(f"Downloading `{gs_url}` to `{pth}`.")

    os.makedirs(os.path.dirname(pth), exist_ok=True)
    tmp_pth = f"{pth}.{uuid.uuid4().hex}.tmp"
    blob = Blob.from_string(gs_url, client=client)
    blob.download_to_filename(tmp_pth)

    os.rename(tmp_pth, pth)
    logger.info(f"Downloaded `{gs_url}` to `{pth}`.")


def upload_file_to_gcs(pth: str, gs_url: str) -> None:
    client = __storage_client()
    logger.debug(f"Uploading `{pth}` to `{gs_url}`.")

    blob = Blob.from_string(gs_url, client=client)
    blob.upload_from_filename(pth)
    logger.info(f"Uploaded `{pth}` to `{gs_url}`.")


def gcs_path_exists(gs_url: str) -> bool:
    client = __storage_client()
    splat = gs_url.split("gs://")[1].split("/")
    bucket = client.bucket(splat[0])
    return Blob(bucket=bucket, name="/".join(splat[1:])).exists(client)


@functools.cache
def __storage_client() -> googleapiclient.discovery.Resource:
    credentials, _ = __credentials()

    return google.cloud.storage.Client(
        project='cornerstone-data',
        credentials=credentials,
    )


@functools.cache
def __credentials() -> ta.Tuple[google.auth.credentials.Credentials, ta.Any]:
    credentials, project_id = google.auth.default(
        scopes=[
            "https://www.googleapis.com/auth/cloud-platform",
            "https://www.googleapis.com/auth/spreadsheets",
            "https://www.googleapis.com/auth/drive",
        ]
    )
    return credentials, project_id


@functools.cache
def __sheets_client() -> googleapiclient.discovery.Resource:
    credentials, _ = __credentials()
    return googleapiclient.discovery.build('sheets', 'v4', credentials=credentials)


@functools.cache
def __drive_client() -> googleapiclient.discovery.Resource:
    credentials, _ = __credentials()
    return googleapiclient.discovery.build('drive', 'v3', credentials=credentials)


DRIVE_MIME_SPREADSHEET = 'application/vnd.google-apps.spreadsheet'
DRIVE_MIME_XLSX = 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet'
DRIVE_MIME_JSON = 'application/json'
DRIVE_MIME_PARQUET = 'application/vnd.apache.parquet'


def download_drive_file(file_id: str, pth: str) -> None:
    """Download a Drive file to ``pth``; a native Google Sheet comes as xlsx.

    Reads into memory before writing, so an open file at ``pth`` is not left
    half-written.
    """
    client = __drive_client()
    meta = (
        client.files()
        .get(fileId=file_id, fields='name,mimeType', supportsAllDrives=True)
        .execute()
    )
    if meta['mimeType'] == DRIVE_MIME_SPREADSHEET:
        request = client.files().export_media(fileId=file_id, mimeType=DRIVE_MIME_XLSX)
    else:
        request = client.files().get_media(fileId=file_id, supportsAllDrives=True)
    buf = io.BytesIO()
    downloader = MediaIoBaseDownload(buf, request)
    done = False
    while not done:
        _, done = downloader.next_chunk()
    os.makedirs(os.path.dirname(os.path.abspath(pth)), exist_ok=True)
    with open(pth, 'wb') as f:
        f.write(buf.getvalue())
    logger.info('downloaded Drive file %s (%s) to %s', file_id, meta['name'], pth)


def upload_drive_file(pth: str, folder_id: str, mime_type: str) -> str:
    """Upload ``pth`` into a Drive folder under its own file name; returns its id.

    A file of the same name already in the folder gets a new version, so its
    id and links stay the same; otherwise a new file is created.
    """
    client = __drive_client()
    name = os.path.basename(pth)
    same_name = [f for f in list_drive_folder(folder_id) if f['name'] == name]
    if len(same_name) > 1:
        raise ValueError(f'{len(same_name)} files named {name} in Drive {folder_id}')
    media = MediaFileUpload(pth, mimetype=mime_type, resumable=True)
    if same_name:
        file_id = same_name[0]['id']
        client.files().update(
            fileId=file_id, media_body=media, supportsAllDrives=True
        ).execute()
    else:
        created = (
            client.files()
            .create(
                body={'name': name, 'parents': [folder_id]},
                media_body=media,
                fields='id',
                supportsAllDrives=True,
            )
            .execute()
        )
        file_id = created['id']
    logger.info('uploaded %s to Drive folder %s as %s', pth, folder_id, file_id)
    return file_id


def list_drive_folder(
    folder_id: str,
    *,
    mime_type: str | None = None,
) -> list[dict[str, str]]:
    """List non-trashed files in a Drive folder, optionally filtered by MIME type.

    Returns one dict per file with keys ``id``, ``name``, and ``mimeType``.
    Pages through results so folders with >1000 entries are fully covered.
    Uses ``supportsAllDrives`` so shared-drive folders work the same way as
    folders in My Drive.

    Args:
        folder_id: Drive folder ID to enumerate.
        mime_type: Optional Drive MIME filter (e.g. ``DRIVE_MIME_SPREADSHEET``
            for native Google Sheets, ``DRIVE_MIME_XLSX`` for ``.xlsx`` exports).
            When omitted, returns every non-trashed file in the folder.

    Returns:
        List of ``{"id": ..., "name": ..., "mimeType": ...}`` dicts.
    """
    if not folder_id:
        raise ValueError('folder_id is required for list_drive_folder.')
    client = __drive_client()
    query_parts = [f"'{folder_id}' in parents", 'trashed=false']
    if mime_type is not None:
        query_parts.append(f"mimeType='{mime_type}'")
    query = ' and '.join(query_parts)

    rows: list[dict[str, str]] = []
    page_token: str | None = None
    while True:
        resp = (
            client.files()
            .list(
                q=query,
                fields='nextPageToken, files(id,name,mimeType)',
                pageSize=1000,
                supportsAllDrives=True,
                includeItemsFromAllDrives=True,
                pageToken=page_token,
            )
            .execute()
        )
        rows.extend(ta.cast(list[dict[str, str]], resp.get('files', [])))
        page_token = resp.get('nextPageToken')
        if not page_token:
            break
    return rows


def create_spreadsheet_in_folder(title: str, folder_id: str) -> str:
    """Create a new Google Sheets spreadsheet in the given Drive folder.

    Uses the Drive API's `files.create` with the Sheets MIME type and the
    folder as a parent. Requires the `drive` scope (already in
    `__credentials`) — the narrower `drive.file` scope only sees files the
    app itself created and cannot access pre-existing folders the caller
    owns, which surfaces as a 404 on `files.create`.

    Args:
        title: Title for the new spreadsheet.
        folder_id: Drive folder ID to place the spreadsheet under.

    Returns:
        The new spreadsheet's ID, suitable for passing to `update_sheet_tab`.
    """
    logger.info('creating spreadsheet "%s" in folder %s', title, folder_id)
    file = (
        __drive_client()
        .files()
        .create(
            body={
                'name': title,
                'mimeType': 'application/vnd.google-apps.spreadsheet',
                'parents': [folder_id],
            },
            fields='id',
            supportsAllDrives=True,
        )
        .execute()
    )
    return ta.cast(str, file['id'])


_TRANSIENT_SHEETS_HTTP_STATUS = frozenset({429, 500, 502, 503, 504})


def _is_transient_sheets_error(exc: BaseException) -> bool:
    """True for transport timeouts / SSL blips and Sheets 429/5xx responses."""
    if isinstance(exc, (TimeoutError, ConnectionError, ssl.SSLEOFError)):
        return True
    if isinstance(exc, HttpError) and exc.resp is not None:
        try:
            return int(exc.resp.status) in _TRANSIENT_SHEETS_HTTP_STATUS
        except (TypeError, ValueError):
            return False
    return False


_retry_transient_sheets = tenacity.retry(
    stop=tenacity.stop_after_attempt(5),
    wait=tenacity.wait_exponential(multiplier=1, min=2, max=30),
    retry=tenacity.retry_if_exception(_is_transient_sheets_error),
    reraise=True,
)


@_retry_transient_sheets
def list_sheet_tabs(sheet_id: str) -> list[str]:
    """Return the ordered list of tab (worksheet) titles in a Google Sheet."""
    client = __sheets_client()
    meta = (
        client.spreadsheets()
        .get(spreadsheetId=sheet_id, fields="sheets.properties.title")
        .execute()
    )
    return [s["properties"]["title"] for s in meta.get("sheets", [])]


@_retry_transient_sheets
def read_sheet_tab(sheet_id: str, tab: str) -> pd.DataFrame:
    """
    Read a Google Sheets tab into a DataFrame.

    The first row is used as column headers. All cells come back as strings —
    callers that need numeric types should coerce column-wise.

    Retries transient Sheets API failures (socket timeouts, SSL EOF, HTTP
    429/5xx) with exponential backoff.

    Args:
        sheet_id: The Google Sheets document ID
        tab: The name of the tab to read
    """
    client = __sheets_client()
    result = (
        client.spreadsheets()
        .values()
        .get(spreadsheetId=sheet_id, range=f"'{tab}'")
        .execute()
    )
    values = result.get("values", [])
    if not values:
        return pd.DataFrame()
    header, *rows = values
    width = len(header)
    normalized = [row + [""] * (width - len(row)) for row in rows]
    return pd.DataFrame(normalized, columns=header)


def update_sheet_tab(
    sheet_id: str,
    tab: str,
    data: pd.DataFrame,
    clean_nans: bool = False,
) -> None:
    """
    Write a DataFrame to a Google Sheets tab, creating the tab if needed.

    Args:
        sheet_id: The Google Sheets document ID
        tab: The name of the tab to write to
        data: The DataFrame to write
        clean_nans: If True, replace NaN values with None
    """
    logger.info(f'updating data "{sheet_id}:{tab}"')
    client = __sheets_client()

    values = data.values.tolist()
    if clean_nans:
        clean_values = []
        for row in values:
            clean_row = [None if pd.isna(val) else val for val in row]
            clean_values.append(clean_row)
        values = clean_values

    try:
        sheet_metadata = client.spreadsheets().get(spreadsheetId=sheet_id).execute()
        sheet_exists = any(
            sheet["properties"]["title"] == tab
            for sheet in sheet_metadata.get("sheets", [])
        )
    except HttpError:
        sheet_exists = False

    # If the sheet doesn't exist, create it
    if not sheet_exists:
        request_body = {"requests": [{"addSheet": {"properties": {"title": tab}}}]}
        client.spreadsheets().batchUpdate(
            spreadsheetId=sheet_id, body=request_body
        ).execute()

    data_range = f"'{tab}'"  # the whole tab

    client.spreadsheets().values().clear(
        spreadsheetId=sheet_id, range=data_range
    ).execute()
    client.spreadsheets().values().update(
        spreadsheetId=sheet_id,
        range=data_range,
        valueInputOption="RAW",
        body={"values": [data.columns.tolist()] + values},
    ).execute()


def delete_default_sheet1(sheet_id: str) -> None:
    """Delete the default ``Sheet1`` tab if other tabs exist.

    Newly-created spreadsheets always have a ``Sheet1`` placeholder.
    Diagnostics runs leave it behind; this helper removes it. No-op if
    ``Sheet1`` doesn't exist or it's the only tab (Google Sheets requires
    at least one tab per spreadsheet).
    """
    client = __sheets_client()
    metadata = client.spreadsheets().get(spreadsheetId=sheet_id).execute()
    sheets = metadata.get("sheets", [])
    sheet1 = next(
        (s for s in sheets if s["properties"]["title"] == "Sheet1"),
        None,
    )
    if sheet1 is None:
        return
    if len(sheets) <= 1:
        logger.info("Skipping Sheet1 deletion on %s: it's the only tab.", sheet_id)
        return
    sheet1_id = sheet1["properties"]["sheetId"]
    client.spreadsheets().batchUpdate(
        spreadsheetId=sheet_id,
        body={"requests": [{"deleteSheet": {"sheetId": sheet1_id}}]},
    ).execute()
    logger.info('deleted default Sheet1 from "%s"', sheet_id)


def list_bucket_files(sub_bucket: str = "") -> pd.DataFrame:
    """
    List all files in the GCS bucket and return a DataFrame
    with columns: full_path, last_modified, created, extension,
    version, hash, base_name, filename, year.

    Parameters
    ----------
    sub_bucket : str
        Subdirectory within the GCS bucket to filter files. Default is "" (all files).

    Returns
    -------
    pandas.DataFrame
        DataFrame with columns:
        - full_path : str
        - last_modified : datetime
        - created : datetime
        - extension : str
        - version : str or None
        - hash : str or None
        - base_name : str
        - filename : str
        - year : str or None

    Examples
    ----------
    >>> list_bucket_files("flowsa/FlowByActivity")
    """
    client = __storage_client()
    bucket = client.bucket("cornerstone-default")
    blobs = bucket.list_blobs()

    file_data = []
    for blob in blobs:
        file_name = blob.name
        last_modified = blob.updated  # datetime object
        created = blob.time_created
        extension = os.path.splitext(file_name)[1]  # includes dot, e.g. '.csv'
        file_data.append(
            {
                "full_path": file_name,
                "last_modified": last_modified,
                "created": created,
                "extension": extension if extension else "",
            }
        )

    # Convert to DataFrame
    df = pd.DataFrame(file_data).query('extension != ""')
    df = (
        df.query('full_path.str.startswith(@sub_bucket)').reset_index(drop=True)
        if sub_bucket
        else df
    )

    # Match package-style version suffixes used in artifact filenames.
    # Some buckets use `v0.1` (two-part) while others use `v0.1.0` (three-part).
    version_pattern = r"v\d+(?:\.\d+){1,2}"
    hash_pattern = r"([a-fA-F0-9]{7})"  # Matches 7-character alphanumeric hash
    year_pattern = r"(\d{4})$"  # Matches 4 digits at the end of base_name

    def extract_base_name(full_path: str) -> str:
        if not isinstance(full_path, str):
            return None
        # Get last part of path
        name_part = re.split(r"/", full_path)[-1]
        # Check for version and hash
        version_match = re.search(version_pattern, name_part)
        hash_match = re.search(hash_pattern, name_part)
        if version_match and hash_match:
            # Everything before version
            return name_part[: version_match.start()].rstrip("_")
        else:
            # Remove extension
            return ".".join(name_part.split('.')[:-1])

    df['filename'] = df['full_path'].apply(
        lambda x: re.split(r"/", x)[-1] if isinstance(x, str) else None
    )
    df['version'] = df['filename'].apply(
        lambda x: (
            re.search(version_pattern, x).group(0)  # type: ignore
            if isinstance(x, str) and re.search(version_pattern, x)
            else None
        )
    )
    df['hash'] = df['filename'].apply(
        lambda x: (
            re.search(hash_pattern, x).group(0)  # type: ignore
            if isinstance(x, str) and re.search(hash_pattern, x)
            else None
        )
    )
    df['base_name'] = df['full_path'].apply(extract_base_name)
    # Extract year if base_name ends with 4 digits
    df['year'] = df['base_name'].apply(
        lambda x: (
            re.search(year_pattern, x).group(0)  # type: ignore
            if isinstance(x, str) and re.search(year_pattern, x)
            else None
        )
    )
    return df


def parse_methodname(
    name: str,
) -> tuple[str, str, str | None, str | None]:
    """
    Split a file name into GCS base stem, extension, and optional
    package version + git hash

    Returns
    -------
    base_stem, extension, tool_version or None, git_hash or None
    """
    stem, extension = os.path.splitext(name)
    # Matches artifact stems like: MethodName_v0.1_2ebb51f
    m = re.compile(
        r'_(v\d+(?:\.\d+){1,2})_([a-fA-F0-9]{7})$',
        re.IGNORECASE,
    ).search(stem)
    if m:
        base_stem = stem[: m.start()]
        return base_stem, extension, m.group(1), m.group(2).lower()
    return stem, extension, None, None


def get_most_recent_from_bucket(name: str, sub_bucket: str) -> list[str]:
    """
    Sorts the bucket by most recent date for the required extension
    and identifies the matching files of that name that share the same version
    and hash

    Parameters
    ----------
    sub_bucket : str
        Subdirectory within the GCS bucket.
    name : str
        Target file name with extension (`methodname`) or
        include version and git hash in file name
        (`methodname_v0.1_2ebb51f`), so specific file is downloaded

    Returns
    ----------
    list of str
        List of filenames corresponding to the most recent version and hash.
        Includes related files such as metadata and logs.

    Examples
    ----------
    >>> len(get_most_recent_from_bucket("BEA_Detail_GrossOutput_IO_2021.parquet",
                                        "flowsa/FlowByActivity"))
    2
    """
    # sub_bucket='flowsa/FlowByActivity'
    # name='BEA_Detail_GrossOutput_IO_2021.parquet'
    n, extension, tool_version, git_hash = parse_methodname(name)
    df = list_bucket_files(sub_bucket)
    if df is None:
        return []

    # subset using "file_name" instead of "name" to work when a user
    # includes a GitHub version and hash
    df = df[df['base_name'] == n]
    df_ext = df[df['extension'] == extension]
    if len(df_ext) == 0:
        return []

    if tool_version is not None:
        df_ext = df_ext[df_ext['version'] == tool_version]
    if git_hash is not None:
        df_ext = df_ext[df_ext['hash'].fillna('').astype(str).str.lower() == git_hash]

    if len(df_ext) == 0:
        return []
    else:
        # TODO: `version` sorting is currently lexicographic because it is kept
        # as a string (e.g., "v0.10.0" may not sort after "v0.2.0").
        # If multi-digit version components appear, parse `version` into ints
        # and sort numerically.
        df_ext = df_ext.sort_values(
            by=["version", "created"], ascending=False
        ).reset_index(drop=True)
        # select first file name in list, extract the file version and git
        # hash, return list of files that include version/hash (to include
        # metadata and log files)
        first = df_ext.iloc[0]
        recent_file = first['filename']
        vh = "_".join(
            [val for val in [first['version'], first['hash']] if pd.notna(val)]
        )
        if vh != '':
            selected_files = [string for string in df['filename'] if vh in string]
        else:
            selected_files = [recent_file]
        return selected_files
