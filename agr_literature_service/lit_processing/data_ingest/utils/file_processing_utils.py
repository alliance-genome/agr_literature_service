import json
import logging
import tarfile
import gzip
import shutil
import time
from typing import List, Optional, Tuple
from urllib import request
from urllib.error import HTTPError
import datetime
from os import environ, path, listdir, remove, makedirs, replace
from os.path import join as path_join, basename
import html
import re

import boto3  # type: ignore
from botocore import UNSIGNED  # type: ignore
from botocore.config import Config  # type: ignore
from botocore.exceptions import ClientError  # type: ignore

from agr_literature_service.lit_processing.utils.tmp_files_utils import init_tmp_dir

init_tmp_dir()

base_path = environ.get('XML_PATH')

logger = logging.getLogger(__name__)


def load_pubmed_resource_basic():
    """
    Load PubMed resource data and build lookup dicts.

    Returns:
        pubmed_by_nlm: dict mapping NLM ID to entry
        nlm_by_issn: dict mapping ISSN value to list of NLM IDs
    """
    filename = base_path + 'pubmed_resource_json/resource_pubmed_all.json'
    f = open(filename)
    resource_data = json.load(f)
    pubmed_by_nlm = dict()
    nlm_by_issn = dict()

    for entry in resource_data:
        nlm = entry['nlm']
        pubmed_by_nlm[nlm] = entry

        # Extract ISSN values from crossReferences (new schema)
        for xref in entry.get('crossReferences', []):
            xref_id = xref.get('id', '')
            if xref_id.startswith('ISSN:'):
                issn_value = xref_id.split(':', 1)[1]
                if issn_value:
                    if issn_value in nlm_by_issn:
                        if nlm not in nlm_by_issn[issn_value]:
                            nlm_by_issn[issn_value].append(nlm)
                    else:
                        nlm_by_issn[issn_value] = [nlm]

        # Backward compatibility: also check legacy printISSN/onlineISSN fields
        if 'printISSN' in entry:
            pissn = entry['printISSN']
            if pissn in nlm_by_issn:
                if nlm not in nlm_by_issn[pissn]:
                    nlm_by_issn[pissn].append(nlm)
            else:
                nlm_by_issn[pissn] = [nlm]
        if 'onlineISSN' in entry:
            oissn = entry['onlineISSN']
            if oissn in nlm_by_issn:
                if nlm not in nlm_by_issn[oissn]:
                    nlm_by_issn[oissn].append(nlm)
            else:
                nlm_by_issn[oissn] = [nlm]

    return pubmed_by_nlm, nlm_by_issn


def save_resource_file(json_storage_path, pubmed_by_nlm, datatype):
    """

    :param json_storage_path:
    :param pubmed_by_nlm:
    :return:
    """

    pubmed_data = dict()
    pubmed_data['data'] = []
    for nlm in pubmed_by_nlm:
        pubmed_data['data'].append(pubmed_by_nlm[nlm])
    json_filename = json_storage_path + 'RESOURCE_' + datatype + '.json'
    write_json(json_filename, pubmed_data)


def write_json(json_filename, dict_to_output):
    """

    :param json_filename:
    :param dict_to_output:
    :return:
    """

    with open(json_filename, "w") as json_file:
        # not sure how to logger from imported function without breaking logger in main function
        # logger.info("Generating JSON for %s", json_filename)
        json_data = json.dumps(dict_to_output, indent=4, sort_keys=True)
        json_file.write(json_data)
        json_file.close()


def chunks(list, size):
    for i in range(0, len(list), size):
        yield list[i:i + size]


DOWNLOAD_TIMEOUT = 300
DOWNLOAD_RETRY_WAIT = 60
DOWNLOAD_CHUNK_SIZE = 1024 * 1024


class IncompleteDownloadError(Exception):
    pass


def _is_retryable(error):
    """A 4xx answer will not change on retry (429, too many requests, may);
    a dropped connection, timeout or 5xx can."""
    if isinstance(error, HTTPError):
        return error.code >= 500 or error.code == 429
    return True


def download_url_to_file(url, file, *, attempts=1, retry_wait=DOWNLOAD_RETRY_WAIT,
                         timeout=DOWNLOAD_TIMEOUT):
    """
    Download url to file, trying up to `attempts` times, and raise the last
    error if every attempt fails. The file appears only once it is complete.

    The body is streamed to disk and its size checked against Content-Length:
    a read in chunks, unlike a single read(), returns a short body without
    error when the server drops the connection. MGI's server does that to its
    271 MB reference file now and then (SCRUM-6846), mid-transfer.
    """
    part_file = file + ".part"
    for attempt in range(1, attempts + 1):
        try:
            with request.urlopen(url, timeout=timeout) as response, open(part_file, "wb") as fh:
                expected = response.headers.get("Content-Length")
                shutil.copyfileobj(response, fh, DOWNLOAD_CHUNK_SIZE)
                received = fh.tell()
            if expected is not None and received != int(expected):
                raise IncompleteDownloadError(f"got {received} of {expected} bytes")
            replace(part_file, file)
            return
        except Exception as e:
            if path.exists(part_file):
                remove(part_file)
            if attempt == attempts or not _is_retryable(e):
                raise
            wait = retry_wait * attempt
            logger.warning("Download attempt %d of %d failed for %s: %s; retrying in %d s",
                           attempt, attempts, url, e, wait)
            time.sleep(wait)


def download_file(url, file, *, required=False, attempts=1):
    """
    Download file from URL to local path.

    If required=True, raise ExcludeListUnavailableError on failure.
    Otherwise, log and continue.
    """
    try:
        logger.info("Downloading %s", url)
        download_url_to_file(url, file, attempts=attempts)
        return True

    except Exception as e:
        logger.error(
            "Error downloading file %s from %s. Error=%s",
            file, url, str(e)
        )

        if required:
            raise

        return False


def download_s3_file(bucket, key, file):
    """
    Download a file from S3 bucket using IAM instance credentials.

    :param bucket: S3 bucket name
    :param key: S3 object key (path within bucket)
    :param file: Local file path to save to
    :return: True on success, False on failure
    """
    try:
        logger.info(f"Downloading s3://{bucket}/{key}")
        s3 = boto3.client('s3')
        s3.download_file(bucket, key, file)
        return True
    except ClientError as e:
        logger.error(f"Error downloading S3 file: {bucket}/{key}. Error={str(e)}")
        return False


def gunzip_file(file_with_path, to_file_dir):

    try:
        file = tarfile.open(file_with_path)
        file.extractall(to_file_dir)
        return True
    except Exception as e:
        logger.error(e)
        return False


def gzip_file(file_with_path):

    gzip_file_with_path = None
    try:
        gzip_file_with_path = file_with_path + ".gz"
        with open(file_with_path, 'rb') as f_in, gzip.open(gzip_file_with_path, 'wb') as f_out:
            shutil.copyfileobj(f_in, f_out)
    except Exception as e:
        logging.error(e)
        gzip_file_with_path = None

    return gzip_file_with_path


def remove_old_files(dir_path, days_old):

    now = datetime.datetime.now()

    # iterate over all files in the directory
    for filename in listdir(dir_path):
        file_path = path.join(dir_path, filename)
        if path.isfile(file_path):
            file_mod_time = datetime.datetime.fromtimestamp(path.getmtime(file_path))
            delta = now - file_mod_time
            if delta.days > days_old:
                remove(file_path)


# Maximum file size (in bytes) below which a PMC image is treated as a
# thumbnail rather than a full figure. Derived from the observed size
# distribution of PMC figure images (SCRUM-6281): genuine thumbnails cluster
# below ~25 KB for gif and ~15 KB for jpg, while full figures are much larger.
# These thresholds are applied to two slightly different measurements: the raw
# file size at ingest, and the gzipped S3 object size in the backfill. For jpeg
# that difference is negligible (already-compressed, raw/gz ~= 1.0), but for gif
# gzip shrinks the LZW stream a bit further (measured raw/gz ~= 1.09 on average,
# up to ~1.15 near the boundary). The gif thumbnail population sits well below
# 20 KB with very few files in 20-30 KB, so this only affects a handful of
# boundary cases; a per-file exact split would require the raw bytes on both
# paths, which is not worth the extra S3 downloads.
THUMBNAIL_MAX_SIZE_BYTES = {
    'gif': 25000,
    'jpg': 15000,
    'jpeg': 15000,
}

# High-throughput supplement datasets (SCRUM-6612): a large tabular/text
# supplement is an HTP data file (screen results, gene lists), not prose for
# curation. Files of these extensions STRICTLY LARGER than the threshold are
# classed htp_supplement instead of supplement, so the conversion /
# entity-extraction pipeline — which selects its sources by file_class —
# leaves them alone. Thresholds per the ticket: 0.5 MB for text-family files,
# 1 MB for Excel (xls added at the curators' request, same rule as xlsx).
HTP_SUPPLEMENT_MIN_BYTES = {
    'txt': 500_000,
    'text': 500_000,
    'tsv': 500_000,
    'csv': 500_000,
    'xls': 1_000_000,
    'xlsx': 1_000_000,
}


def is_htp_supplement_by_size(file_extension, file_size):
    """True when a supplement of this extension/size is a high-throughput
    data file. Size unknown -> False (stay a plain supplement)."""
    min_bytes = HTP_SUPPLEMENT_MIN_BYTES.get(file_extension.lower())
    return min_bytes is not None and file_size is not None and file_size > min_bytes


def is_thumbnail_by_size(file_extension, file_size):
    """Return True if an image of this extension and size is a thumbnail."""
    if file_size is None:
        return False
    max_size = THUMBNAIL_MAX_SIZE_BYTES.get(file_extension.lower())
    return max_size is not None and file_size < max_size


# Publisher inline-image naming: Taylor & Francis ships inline equation /
# formatted-text snippets as "<article>_ILM<n>" (e.g. KRNB_A_2685379_ILM0001).
# These are neither figures nor thumbnails of figures, so they get their own
# file_class (SCRUM-6095). Anchored to the suffix to avoid matching author
# names that merely contain "ilm" (Yilmaz, Egilmez, Tilmann, ...).
INLINE_IMAGE_RE = re.compile(r'_ILM\d+$', re.IGNORECASE)


def is_inline_image(file_name):
    """Return True for publisher inline-image files (e.g. '..._ILM0001')."""
    return bool(INLINE_IMAGE_RE.search(file_name))


# Taylor & Francis ship each figure as an online-color rendition ("<figure>_OC")
# and a print black-and-white rendition ("<figure>_PB"), and EACH rendition
# comes as a full-size .jpg plus a small .gif thumbnail. So the size/thumbnail
# rules run first (catching the small _OC.gif/_PB.gif previews); only among the
# surviving full-size images is a _PB a duplicate of its _OC twin (SCRUM-6095).
PRINT_BW_RE = re.compile(r'_PB$', re.IGNORECASE)


def is_print_bw(file_name):
    """Return True for a Taylor & Francis print black-and-white rendition ('..._PB')."""
    return bool(PRINT_BW_RE.search(file_name))


def has_color_twin(file_name, sibling_display_names):
    """Return True if a print-B&W file has a same-figure online-color companion.

    ``sibling_display_names`` is the set of display names (without extension) of
    the other files in the same reference/package. A ``..._PB`` file has a twin
    when the corresponding ``..._OC`` name is present.
    """
    if not sibling_display_names or not is_print_bw(file_name):
        return False
    oc_twin = PRINT_BW_RE.sub('_OC', file_name).lower()
    return oc_twin in {name.lower() for name in sibling_display_names}


def is_paired_thumbnail(file_extension, file_size, sibling_sizes):
    """Return True if this gif is a reduced-size preview of a larger same-named
    companion image (SCRUM-6095).

    The absolute size cutoff (``is_thumbnail_by_size``) misses "large"
    thumbnails: some publishers ship a gif preview that is above the cutoff
    (e.g. ~73 KB) alongside an even larger same-named jpg master (e.g. ~340 KB).
    In that case the gif is still the thumbnail. We detect it structurally: a
    gif is a thumbnail when a same-named jpg/jpeg companion exists and is
    larger than the gif.

    Only gifs are reclassified this way; the jpg/jpeg is treated as the
    full-resolution master (data analysis shows the thumbnail is the gif in
    essentially all paired cases).

    ``sibling_sizes`` maps the file_extension of other files sharing this
    file's display name (within the same reference) to their size in bytes.
    """
    if file_size is None or not sibling_sizes:
        return False
    if file_extension.lower() != 'gif':
        return False
    for sib_ext, sib_size in sibling_sizes.items():
        if sib_ext.lower() in ('jpg', 'jpeg') and sib_size is not None \
                and sib_size > file_size:
            return True
    return False


def classify_pmc_file(file_name, file_extension, file_size=None, sibling_sizes=None,
                      sibling_display_names=None):
    # webp: the PMC Cloud Service article datasets (which replaced the FTP/OA
    # packages in August 2026) ship figures as .webp, one per figure with no
    # thumbnail sibling, so webp is name-classified only - it has no entry in
    # THUMBNAIL_MAX_SIZE_BYTES and no paired-thumbnail rule (SCRUM-6606).
    image_related_file_extensions = ['jpg', 'jpeg', 'gif', 'tif', 'tiff', 'png', 'webp']
    ext = file_extension.lower()
    if ext == "nxml":
        return "nXML"
    if ext in image_related_file_extensions:
        # Inline images (equation / formatted-text snippets, e.g. Taylor &
        # Francis "..._ILM<n>") are neither figures nor thumbnails. Check first
        # since they are small and would otherwise be classed by size.
        if is_inline_image(file_name):
            return "inline_image"
        # Some publishers (e.g. JoVE, Royal Society) label thumbnails in the
        # file name; honor that regardless of size.
        if "thumb" in file_name.lower():
            return "thumbnail"
        # Small images are thumbnails: PMC packages ship most figures as a
        # large image plus a small same-named thumbnail that is NOT named
        # "thumb". This also catches the small _OC.gif/_PB.gif rendition
        # thumbnails before the color/B&W rule below.
        if is_thumbnail_by_size(ext, file_size):
            return "thumbnail"
        # Above the size cutoff a gif can still be a thumbnail when it is the
        # smaller half of a same-named gif/jpg pair (SCRUM-6095).
        if is_paired_thumbnail(ext, file_size, sibling_sizes):
            return "thumbnail"
        # Among the remaining full-size images, a Taylor & Francis print-B&W
        # rendition ("..._PB") is a duplicate when its color twin ("..._OC") is
        # present. Everything else (including the _OC rendition and a sole _PB
        # with no twin) is a figure (SCRUM-6095).
        if is_print_bw(file_name) and has_color_twin(file_name, sibling_display_names):
            return "bw_duplicate"
        return "figure"
    # Large tabular/text supplements are HTP data files (SCRUM-6612). The
    # root-name overrides in determine_file_class still run after this, so a
    # full-text txt matching the package's XML root keeps its 'txt' class
    # regardless of size.
    if is_htp_supplement_by_size(ext, file_size):
        return "htp_supplement"
    return "supplement"


class ExcludeListUnavailableError(RuntimeError):
    """Raised when a required remote exclude PMID list cannot be retrieved."""
    def __init__(self, mod: str, url: str, error: str):
        super().__init__(
            f"[{mod}] Required exclude PMID list is unavailable.\n"
            f"URL: {url}\n"
            f"Error: {error}"
        )
        self.mod = mod
        self.url = url
        self.error = error


# The root element of a PubMed baseline/update file. From the 2027 baseline it
# carries namespace declarations (<PubmedArticleSet xmlns:xlink=... xmlns:mml=...>),
# so it can't be matched as the bare "<PubmedArticleSet>" (SCRUM-7056).
PUBMED_ARTICLE_SET_START = re.compile(r'<PubmedArticleSet\b[^>]*>')
PUBMED_PMID = re.compile(r'<PMID Version="1">(\d+)</PMID>')


def split_pubmed_file(content: str) -> Tuple[str, str, List[str], str]:
    """Split a PubMed baseline/update file into (header, root start tag,
    article records, what follows the last article).

    The header is the XML declaration and DOCTYPE. Each record is the text of
    one PubmedArticle without its closing tag; the last part holds the
    DeleteCitation block of an update file.
    """
    match = PUBMED_ARTICLE_SET_START.search(content)
    if match is None:
        raise ValueError("no <PubmedArticleSet> element in the PubMed file")
    records = content[match.end():].split("</PubmedArticle>")
    end_of_content = records.pop()
    return content[:match.start()], match.group(0), records, end_of_content


def get_record_pmid(record: str) -> Optional[str]:
    """The PMID of an article record: the first <PMID Version="1"> in it is the
    MedlineCitation's (CommentsCorrections PMIDs come later)."""
    match = PUBMED_PMID.search(record)
    return match.group(1) if match else None


def get_deleted_pmids(end_of_content: str) -> List[str]:
    """The PMIDs in the DeleteCitation block after the last article, however
    the lines are indented."""
    if "<DeleteCitation>" not in end_of_content:
        return []
    block = end_of_content.split("<DeleteCitation>", 1)[1].split("</DeleteCitation>", 1)[0]
    return PUBMED_PMID.findall(block)


def get_pmids_from_exclude_list(mod=None):
    """
    Return a set of PMIDs (no 'PMID:' prefix) to exclude.

    For WB and XB:
      - the remote exclude list is REQUIRED
      - failure to retrieve it raises ExcludeListUnavailableError
      - local cached files are NOT used as fallback
    """

    data_path = path.join(
        path.dirname(path.dirname(path.abspath(__file__))),
        "pubmed_ingest",
        "data_for_pubmed_processing",
    )

    exclude_pmid_file = None

    # Global exclude list (non-fatal)
    if mod is None:
        exclude_pmid_file = path.join(data_path, "pmids_to_excude.txt")

    else:
        mod_false_positive_file = {
            "WB": "WB_false_positive_pmids.txt",
            "XB": "XB_false_positive_pmids.txt",
            "ZFIN": "ZFIN_false_positive_pmids.txt",
        }
        mod_to_fp_pmids_url = {
            "WB": "https://caltech-curation.textpressolab.com/files/pub/agr_upload/pap_papers/rejected_pmids",
            "XB": "https://ftp.xenbase.org/pub/DataExchange/AGR/XB_false_positive_pmids.txt",
        }

        if mod in mod_false_positive_file:
            exclude_pmid_file = path.join(
                data_path, mod_false_positive_file[mod]
            )

            # WB / XB: remote file is REQUIRED
            if mod in mod_to_fp_pmids_url:
                fp_url = mod_to_fp_pmids_url[mod]
                try:
                    download_file(fp_url, exclude_pmid_file, required=True)
                except Exception as e:
                    raise ExcludeListUnavailableError(
                        mod=mod,
                        url=fp_url,
                        error=str(e),
                    ) from e

    exclude_pmids = set()
    if exclude_pmid_file and path.exists(exclude_pmid_file):
        with open(exclude_pmid_file, "r", encoding="utf-8") as infile_fh:
            exclude_pmids = {
                line.strip().replace("PMID:", "")
                for line in infile_fh
                if line.strip()
            }

    return exclude_pmids


def remove_surrogates(text):
    """
    to deal with error like the following:
    'utf-8' codec can't encode characters in position 163848625-163848626:
    surrogates not allowed
    """

    if text:
        return re.sub(r'[\uD800-\uDFFF]', '', text)
    return text


def escape_special_characters(text):

    if text:
        text = remove_surrogates(text)

        # Unescape HTML entities
        text = html.unescape(text)

        ## escape any newline, carriage return, and tab
        if "\n" in text or "\r" in text or "\t" in text:
            text = text.replace('\n', '\\n').replace('\r', '\\r').replace('\t', '\\t')

        ## escape double quote
        # text = text.replace('"', '\\"')

    return text


# PMC Open Access S3 utilities
# As of August 2026, PMC FTP service is deprecated in favor of AWS S3
# See: https://ncbiinsights.ncbi.nlm.nih.gov/2026/02/12/pmc-article-dataset-distribution-services/

PMC_OA_S3_BUCKET = "pmc-oa-opendata"


def normalize_pmcid(pmcid: str) -> str:
    """
    Normalize PMC ID to canonical format 'PMC123456' (uppercase, no prefix).

    Handles various input formats:
      - 'PMCID:PMC123' -> 'PMC123'
      - 'PMC123' -> 'PMC123'
      - 'pmc123' -> 'PMC123'
      - '123456' -> 'PMC123456'

    Args:
        pmcid: PMC ID in any common format

    Returns:
        Normalized PMC ID (e.g., 'PMC123456')
    """
    s = pmcid.strip().upper()
    if s.startswith("PMCID:"):
        s = s.split(":", 1)[1]
    if not s.startswith("PMC"):
        s = f"PMC{s}"
    return s


# Cached S3 client for PMC OA bucket (anonymous access)
_pmc_oa_s3_client = None


def get_pmc_oa_s3_client():
    """
    Get an S3 client configured for anonymous access to the PMC Open Access bucket.
    Client is cached as a module-level singleton for performance.

    Includes retry configuration for transient S3 errors (SlowDown, connection resets).

    Returns:
        boto3 S3 client configured with anonymous credentials and retry logic
    """
    global _pmc_oa_s3_client
    if _pmc_oa_s3_client is None:
        _pmc_oa_s3_client = boto3.client(
            's3',
            config=Config(
                signature_version=UNSIGNED,
                retries={'max_attempts': 5, 'mode': 'adaptive'}
            )
        )
    return _pmc_oa_s3_client


def list_pmc_package_versions(pmcid: str) -> list:
    """
    List all available versions of a PMC package in S3.

    Args:
        pmcid: PMC ID (e.g., 'PMC10009402' or '10009402')

    Returns:
        List of version prefixes (e.g., ['PMC10009402.1/', 'PMC10009402.2/'])
    """
    pmcid = normalize_pmcid(pmcid)

    s3_client = get_pmc_oa_s3_client()

    try:
        # Use paginator to handle >1000 versions (unlikely but consistent with list_pmc_package_files)
        paginator = s3_client.get_paginator('list_objects_v2')
        pages = paginator.paginate(
            Bucket=PMC_OA_S3_BUCKET,
            Prefix=f"{pmcid}.",
            Delimiter='/'
        )
        prefixes = []
        for page in pages:
            for p in page.get('CommonPrefixes', []):
                prefixes.append(p['Prefix'])
        return sorted(prefixes)
    except ClientError as e:
        logger.error(f"Error listing PMC package versions for {pmcid}: {e}")
        return []


def get_latest_pmc_version(pmcid: str) -> Optional[str]:
    """
    Get the latest version prefix for a PMC package.

    Args:
        pmcid: PMC ID (e.g., 'PMC10009402' or '10009402')

    Returns:
        Latest version prefix (e.g., 'PMC10009402.2') or None if not found
    """
    versions = list_pmc_package_versions(pmcid)
    if versions:
        # Return the highest version number (remove trailing /)
        return versions[-1].rstrip('/')
    return None


def list_pmc_package_files(pmcid: str, version: str = None) -> list:
    """
    List all files in a PMC package.

    Args:
        pmcid: PMC ID (e.g., 'PMC10009402')
        version: Specific version (e.g., '1') or None for latest

    Returns:
        List of file keys in the package
    """
    pmcid = normalize_pmcid(pmcid)

    if version:
        prefix = f"{pmcid}.{version}/"
    else:
        latest = get_latest_pmc_version(pmcid)
        if not latest:
            return []
        prefix = f"{latest}/"

    s3_client = get_pmc_oa_s3_client()

    try:
        # Use paginator to handle >1000 files
        paginator = s3_client.get_paginator('list_objects_v2')
        pages = paginator.paginate(Bucket=PMC_OA_S3_BUCKET, Prefix=prefix)
        files = []
        for page in pages:
            for obj in page.get('Contents', []):
                files.append(obj['Key'])
        return files
    except ClientError as e:
        logger.error(f"Error listing PMC package files for {pmcid}: {e}")
        return []


def download_pmc_package_from_s3(pmcid: str, dest_dir: str, version: str = None) -> bool:
    """
    Download all files from a PMC package to a local directory.

    Args:
        pmcid: PMC ID (e.g., 'PMC10009402' or '10009402')
        dest_dir: Local directory to download files to
        version: Specific version or None for latest

    Returns:
        True if successful, False otherwise
    """
    pmcid = normalize_pmcid(pmcid)

    if not version:
        # Check if package exists
        if not get_latest_pmc_version(pmcid):
            logger.warning(f"No PMC package found for {pmcid}")
            return False

    s3_client = get_pmc_oa_s3_client()
    files = list_pmc_package_files(pmcid, version)

    if not files:
        logger.warning(f"No files found for {pmcid}")
        return False

    # Create destination directory
    package_dir = path_join(dest_dir, pmcid)
    makedirs(package_dir, exist_ok=True)

    try:
        for file_key in files:
            file_name = basename(file_key)
            local_path = path_join(package_dir, file_name)
            logger.info(f"Downloading {file_key} to {local_path}")
            s3_client.download_file(PMC_OA_S3_BUCKET, file_key, local_path)
        return True
    except ClientError as e:
        logger.error(f"Error downloading PMC package {pmcid}: {e}")
        return False


def download_pmc_file_from_s3(pmcid: str, file_name: str, dest_path: str,
                              version: str = None) -> bool:
    """
    Download a specific file from a PMC package.

    Args:
        pmcid: PMC ID (e.g., 'PMC10009402')
        file_name: Name of the file to download (e.g., 'PMC10009402.1.pdf')
        dest_path: Full local path to save the file
        version: Specific version or None for latest

    Returns:
        True if successful, False otherwise
    """
    pmcid = normalize_pmcid(pmcid)

    if version:
        prefix = f"{pmcid}.{version}"
    else:
        latest = get_latest_pmc_version(pmcid)
        if not latest:
            logger.warning(f"No PMC package found for {pmcid}")
            return False
        prefix = latest

    s3_client = get_pmc_oa_s3_client()
    file_key = f"{prefix}/{file_name}"

    try:
        s3_client.download_file(PMC_OA_S3_BUCKET, file_key, dest_path)
        return True
    except ClientError as e:
        logger.error(f"Error downloading {file_key}: {e}")
        return False


def get_pmc_package_metadata(pmcid: str, version: str = None) -> dict:
    """
    Get metadata JSON for a PMC package.

    Args:
        pmcid: PMC ID (e.g., 'PMC10009402')
        version: Specific version or None for latest

    Returns:
        Metadata dict or empty dict if not found
    """
    pmcid = normalize_pmcid(pmcid)

    if version:
        prefix = f"{pmcid}.{version}"
    else:
        latest = get_latest_pmc_version(pmcid)
        if not latest:
            return {}
        prefix = latest

    s3_client = get_pmc_oa_s3_client()
    json_key = f"{prefix}/{prefix}.json"

    try:
        response = s3_client.get_object(Bucket=PMC_OA_S3_BUCKET, Key=json_key)
        return json.loads(response['Body'].read().decode('utf-8'))
    except ClientError as e:
        logger.debug(f"No metadata found for {pmcid}: {e}")
        return {}
