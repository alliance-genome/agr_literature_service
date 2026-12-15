"""
Full-text index of converted Markdown (SCRUM-7110).

One Elasticsearch document per reference that has converted Markdown. Main-text
sentences and supplement sentences are kept in two array fields; each array
value is one sentence, and a large position_increment_gap keeps phrase and
interval queries from matching across two sentences, which is what makes
"same sentence" search possible without one document per sentence.

The index is separate from the reference index and is not fed by Debezium:
the referencefile crud functions call ``schedule_fulltext_sync`` whenever a
merged Markdown file is added, deleted, moved or re-classed, and the document
for that reference is rebuilt from the Markdown currently in the database
(deleted when none is left). ``build_fulltext_index.py`` backfills and
reconciles the whole index.

Everything here is a no-op when FULLTEXT_ELASTICSEARCH_HOST is not set.
"""
import gzip
import hashlib
import logging
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Optional, Set

import boto3  # type: ignore
from elasticsearch import Elasticsearch, NotFoundError
from sqlalchemy.orm import Session

from agr_literature_service.api.config import config

logger = logging.getLogger(__name__)

MAIN_MD_CLASS = "converted_merged_main"
SUPPLEMENT_MD_CLASS = "converted_merged_supplement"
FULLTEXT_MD_CLASSES = (MAIN_MD_CLASS, SUPPLEMENT_MD_CLASS)

# Positions between two sentences of the same field. Sentence queries use
# max_gaps below this, so their terms can never be matched across sentences.
SENTENCE_POSITION_GAP = 1000
# Sentences longer than this many characters are table rows or extraction
# noise; they are cut, not dropped, so their start stays searchable.
MAX_SENTENCE_CHARS = 5000

FULLTEXT_INDEX_SETTINGS: Dict[str, Any] = {
    "settings": {
        "index": {
            "number_of_shards": 2,
            "number_of_replicas": 0,
            "codec": "best_compression",
            "refresh_interval": "30s",
            "max_result_window": 50000,
            "highlight.max_analyzed_offset": 10000000,
        },
        "analysis": {
            "analyzer": {
                # no stemming, so a term matches the same words in ES and in the
                # per-sentence checks done in Python
                "fulltext_analyzer": {
                    "type": "custom",
                    "tokenizer": "standard",
                    "filter": ["lowercase", "asciifolding"],
                }
            }
        },
    },
    "mappings": {
        "dynamic": "strict",
        "properties": {
            "curie": {"type": "keyword"},
            "reference_id": {"type": "long"},
            "sentences": {
                "type": "text",
                "analyzer": "fulltext_analyzer",
                "position_increment_gap": SENTENCE_POSITION_GAP,
                "index_options": "offsets",
            },
            "supplement_sentences": {
                "type": "text",
                "analyzer": "fulltext_analyzer",
                "position_increment_gap": SENTENCE_POSITION_GAP,
                "index_options": "offsets",
            },
            "files": {"type": "object", "enabled": False},
            "content_hash": {"type": "keyword"},
            "sentence_count": {"type": "integer"},
            "supplement_sentence_count": {"type": "integer"},
            "indexed_at": {"type": "date"},
        },
    },
}


def fulltext_enabled() -> bool:
    return bool(config.FULLTEXT_ELASTICSEARCH_HOST)


def get_fulltext_es(timeout: int = 60) -> Elasticsearch:
    return Elasticsearch(
        hosts=f"{config.FULLTEXT_ELASTICSEARCH_HOST}:{config.FULLTEXT_ELASTICSEARCH_PORT}",
        timeout=timeout,
        max_retries=3,
        retry_on_timeout=True,
    )


def ensure_fulltext_index(es: Optional[Elasticsearch] = None) -> None:
    es = es or get_fulltext_es()
    index = config.FULLTEXT_ELASTICSEARCH_INDEX
    if not es.indices.exists(index=index):
        es.indices.create(index=index, body=FULLTEXT_INDEX_SETTINGS)


def content_hash(md5sums: Iterable[str]) -> str:
    """Identifies the set of Markdown files a document was built from."""
    return hashlib.sha1("|".join(sorted(md5sums)).encode()).hexdigest()


def is_fulltext_md(file_class: Optional[str], file_extension: Optional[str]) -> bool:
    return file_class in FULLTEXT_MD_CLASSES and (file_extension or "").lower() == "md"


def _md_rows_for_reference(db: Session, reference_id: int) -> List[Any]:
    from agr_literature_service.api.models import ReferencefileModel
    return db.query(ReferencefileModel).filter(
        ReferencefileModel.reference_id == reference_id,
        ReferencefileModel.file_class.in_(FULLTEXT_MD_CLASSES),
        ReferencefileModel.file_extension == "md",
    ).order_by(ReferencefileModel.referencefile_id).all()


def read_md_from_s3(md5sum: str, s3_client: Any = None) -> str:
    """Read a stored (gzipped) Markdown file straight from S3 into memory."""
    from agr_literature_service.api.crud.referencefile_utils import get_s3_folder_from_md5sum
    s3_client = s3_client or boto3.client("s3")
    key = f"{get_s3_folder_from_md5sum(md5sum)}/{md5sum}.gz"
    body = s3_client.get_object(Bucket=config.BUCKET_NAME, Key=key)["Body"].read()
    return gzip.decompress(body).decode("utf-8", errors="replace")


def markdown_to_sentences(markdown: str) -> List[str]:
    """Sentences of an ABC Markdown file: title, abstract, body, figure and table
    text and back matter, without the bibliography (cited titles would match)."""
    from agr_abc_document_parsers import read_markdown, extract_sentences
    doc = read_markdown(markdown)
    sentences = []
    for sentence in extract_sentences(doc):
        sentence = " ".join(sentence.split())
        if sentence:
            sentences.append(sentence[:MAX_SENTENCE_CHARS])
    return sentences


def build_fulltext_document(curie: str, reference_id: int, md_files: List[Dict[str, Any]],
                            s3_client: Any = None) -> Dict[str, Any]:
    """md_files: dicts with referencefile_id, md5sum, file_class, display_name."""
    sentences: List[str] = []
    supplement_sentences: List[str] = []
    files = []
    for md_file in md_files:
        try:
            file_sentences = markdown_to_sentences(read_md_from_s3(md_file["md5sum"], s3_client))
        except Exception as e:  # a broken file must not keep the others out
            logger.warning("Full-text index: skipping %s (%s) of %s: %s",
                           md_file["display_name"], md_file["md5sum"], curie, e)
            continue
        if md_file["file_class"] == MAIN_MD_CLASS:
            sentences.extend(file_sentences)
        else:
            supplement_sentences.extend(file_sentences)
        files.append({**md_file, "sentence_count": len(file_sentences)})
    return {
        "curie": curie,
        "reference_id": reference_id,
        "sentences": sentences,
        "supplement_sentences": supplement_sentences,
        "files": files,
        "content_hash": content_hash(f["md5sum"] for f in md_files),
        "sentence_count": len(sentences),
        "supplement_sentence_count": len(supplement_sentences),
        "indexed_at": datetime.now(timezone.utc).isoformat(),
    }


def sync_reference_fulltext(db: Session, reference_id: int, es: Optional[Elasticsearch] = None,
                            s3_client: Any = None) -> str:
    """Make the reference's full-text document match its current Markdown files.

    Returns "indexed", "deleted" or "skipped" (nothing to do)."""
    from agr_literature_service.api.models import ReferenceModel
    es = es or get_fulltext_es()
    index = config.FULLTEXT_ELASTICSEARCH_INDEX
    reference = db.query(ReferenceModel.curie).filter(ReferenceModel.reference_id == reference_id).one_or_none()
    rows = _md_rows_for_reference(db, reference_id) if reference is not None else []
    doc_id = str(reference_id)
    if not rows:
        try:
            es.delete(index=index, id=doc_id)
            return "deleted"
        except NotFoundError:
            return "skipped"
    md_files = [{"referencefile_id": row.referencefile_id, "md5sum": row.md5sum,
                 "file_class": row.file_class, "display_name": row.display_name} for row in rows]
    document = build_fulltext_document(reference.curie, reference_id, md_files, s3_client)
    es.index(index=index, id=doc_id, body=document)
    return "indexed"


# ----------------------------- background sync -----------------------------

_executor: Optional[ThreadPoolExecutor] = None
_executor_lock = threading.Lock()
_pending: Set[int] = set()
_pending_lock = threading.Lock()


def _get_executor() -> ThreadPoolExecutor:
    global _executor
    with _executor_lock:
        if _executor is None:
            _executor = ThreadPoolExecutor(max_workers=2, thread_name_prefix="fulltext-sync")
        return _executor


def _run_sync(reference_id: int) -> None:
    # Taken off the pending set before reading the database, so a change that
    # commits while this runs schedules one more rebuild instead of being lost.
    with _pending_lock:
        _pending.discard(reference_id)
    from agr_literature_service.api.database.main import SessionLocal
    try:
        with SessionLocal() as db:
            result = sync_reference_fulltext(db, reference_id)
        logger.info("Full-text index: reference_id %s %s", reference_id, result)
    except Exception as e:
        logger.warning("Full-text index: sync of reference_id %s failed: %s", reference_id, e)


def schedule_fulltext_sync(reference_ids: Iterable[Optional[int]]) -> None:
    """Rebuild (or delete) the full-text documents of these references in the
    background. Called by the referencefile crud functions after they commit a
    change to a merged Markdown file, so the API and scripts both keep the index
    in step. Never raises: the index is a search aid, and the weekly reconcile
    of build_fulltext_index.py repairs anything a failed sync leaves behind."""
    if not fulltext_enabled():
        return
    for reference_id in {r for r in reference_ids if r is not None}:
        with _pending_lock:
            if reference_id in _pending:
                continue
            _pending.add(reference_id)
        try:
            _get_executor().submit(_run_sync, int(reference_id))
        except Exception as e:
            with _pending_lock:
                _pending.discard(reference_id)
            logger.warning("Full-text index: could not schedule reference_id %s: %s", reference_id, e)
