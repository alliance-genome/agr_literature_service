import copy
from concurrent.futures import ThreadPoolExecutor
from collections import defaultdict
from typing import Dict, List, Any, Optional, Set, cast
import logging
import re
import unicodedata
from datetime import datetime, date, time, timezone
from time import perf_counter

from elasticsearch import Elasticsearch, helpers
from agr_literature_service.api.config import config
from agr_literature_service.api.crud import fulltext_search_crud
from agr_literature_service.api.database.main import SessionLocal

from fastapi import HTTPException, status

from agr_literature_service.api.crud.topic_entity_tag_utils import get_map_ateam_curies_to_names
from agr_literature_service.api.crud.workflow_tag_crud import atp_get_all_descendants
from agr_literature_service.lit_processing.utils.db_read_utils import (
    get_mod_abbreviations,
    get_cross_reference_curie_prefixes,
    get_resource_titles_by_ids,
)

from agr_literature_service.api.crud.search_ranking import (
    TEXT_FIELDS,
    strip_orcid_prefix_for_free_text,
    add_simple_text_field_query,
    build_all_text_query,
    nested_author_name_match_any,
    nested_author_name_exact_keyword,
    nested_author_name_prefix_keyword,
    nested_author_name_match_prefix,
    nested_author_name_exact_token,
    apply_scoring_and_sort,
    build_author_bucket_function_score,
    author_bucket_sort,
    build_content_gate_filter,
)
from agr_literature_service.api.crud.search_filters import (
    apply_all_date_filters,
)

logger = logging.getLogger(__name__)

# ksqlDB indexes a reference with no resource as resource_id "__EMPTY__"
RESOURCE_EMPTY_SENTINEL = "__EMPTY__"

file_workflow_root_ids = ["ATP:0000140", "ATP:0000161"]
reference_classification_root_ids = ["ATP:0000165"]
entity_extraction_root_ids = ["ATP:0000172"]
manual_indexing_root_ids = ["ATP:0000273"]
curation_classification_root_ids = ["ATP:0000311", "ATP:0000210"]
# SCRUM-6467: abstract classification (generic and ZFIN molecular probe states) sits
# directly under the workflow root, outside every other facet's roots.
abstract_classification_root_ids = ["ATP:0000379"]
community_curation_classification_root_ids = ["ATP:0000235"]
first_pass_curation_root_ids = ["ATP:0000329"]
email_extraction_root_ids = ["ATP:0000354"]
# SCRUM-6490: author-person curation and author review
author_workflow_root_ids = ["ATP:0000375", "ATP:0000388"]

# Per-MOD size of the nested workflow_tag_ids terms aggregation. The Workflow
# facet categories are built from these buckets, so a MOD's tags that fall
# outside its top N silently vanish from every category (SCRUM-6583).
MIN_WORKFLOW_TAG_IDS_AGG_SIZE = 100


def get_workflow_tag_ids_agg_size(facets_limits: Dict[str, Any]) -> int:
    """
    Size of the per-MOD workflow_tag_ids terms aggregation.

    facets_limits["workflow_tags.workflow_tag_id.keyword"] may RAISE the size
    (the advanced-query vocab fetch asks for the full per-MOD vocabulary,
    SCRUM-6398) but never lower it below MIN_WORKFLOW_TAG_IDS_AGG_SIZE: the UI
    sends its generic initial facet limit (10) for this key on every search,
    which kept only each MOD's 10 most frequent tags and emptied categories
    such as reference classification (SCRUM-6583).
    """
    requested = facets_limits.get("workflow_tags.workflow_tag_id.keyword") or 0
    return max(int(requested), MIN_WORKFLOW_TAG_IDS_AGG_SIZE)

WORKFLOW_FACETS = [
    "file_workflow",
    "manual_indexing",
    "entity_extraction",
    "reference_classification",
    "curation_classification",
    "abstract_classification",
    "community_curation",
    "first_pass_curation",
    "email_extraction",
    "author_workflow"
]

CURATION_CLASSIFICATION_TAG_FACETS = [
    "predicted_indexing_priority",
    "indexing_priority"
]

# Accepts: ORCID:0000-... (any case), orcid:..., or bare 0000-....
_ORCID_INPUT = re.compile(r'(?i)^(?:\s*orcid:\s*)?([0-9]{4}-[0-9]{4}-[0-9]{4}-[0-9Xx]{4})\s*$')

_XREF_BARE_PATTERNS = [
    re.compile(r"^10\.\d{4,9}/\S+$", re.I),        # DOI
    re.compile(r"^pmcid:?pmc\d+$", re.I),          # PMCID or PMCID:PMC123456
    re.compile(r"^pmc\d+$", re.I),                 # bare PMC123456
    re.compile(r"^wbpaper\d+$", re.I),             # WBPaper00064897
    re.compile(r"^zdb-[A-Z]+-\d{6}-\d+$", re.I),   # ZDB-PUB-YYYYMM-#
    re.compile(r"^xb-art-\d+$", re.I),             # XB-ART-59278
    re.compile(r"^fbrf\d+$", re.I),                # FBrf0076951
    re.compile(r"^s\d{9}$", re.I),                 # SGD S000339612 / S100000615
    re.compile(r"^\d{1,}$"),                       # plain numeric (PMID / MGI / RGD, etc.)
]


# flake8: noqa: C901
def search_references(
    query: str = None,
    facets_values: Dict[str, List[str]] = None,
    negated_facets_values: Dict[str, List[str]] = None,
    size_result_count: Optional[int] = 10,
    # None = caller has no ordering opinion (relevance ordering with a recency
    # tie-break). Only an explicit "asc"/"desc" — the UI's Oldest/Newest first —
    # switches to chronological ordering; a "desc" DEFAULT here would make
    # internal callers that omit the argument (e.g. sort_crud's needs-review
    # keyword search) silently lose relevance ranking (PR #1290 review).
    sort_by_published_date_order: Optional[str] = None,
    page: Optional[int] = 1,
    facets_limits: Dict[str, int] = None,
    return_facets_only: bool = False,
    author_filter: Optional[str] = None,
    date_pubmed_modified: Optional[List[str]] = None,
    date_pubmed_arrive: Optional[List[str]] = None,
    date_published: Optional[List[str]] = None,
    date_created: Optional[List[str]] = None,
    query_fields: str = None,
    partial_match: bool = True,
    tet_nested_facets_values: Optional[Dict] = None,
    tet_advanced_query: Optional[Dict] = None,
    sort: Optional[List[Dict[str, Any]]] = None,
    fulltext_scope: Optional[str] = None,
    include_fulltext_passages: bool = False,
    fulltext_sources: Optional[List[str]] = None,
):
    has_any_input = any([
        query, facets_values, author_filter, date_pubmed_modified, date_pubmed_arrive,
        date_published, date_created, tet_nested_facets_values, tet_advanced_query, sort
    ])
    if not has_any_input and not return_facets_only:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="requested a search but no query/filters provided",
        )

    # Full-text index (SCRUM-7110). Full text: the text is searched in the full
    # text too. Sentence: the text and the selected entities are matched in
    # single sentences of the full text only, so the text is not also matched
    # against title/abstract.
    fulltext_plan = None
    if not return_facets_only:
        fulltext_plan = fulltext_search_crud.plan_fulltext_search(
            fulltext_scope, query, query_fields, tet_advanced_query, tet_nested_facets_values,
            fulltext_sources)
    if fulltext_plan is not None and fulltext_plan.scope == fulltext_search_crud.SCOPE_SENTENCE:
        query = None

    if facets_limits is None:
        facets_limits = {}
    if size_result_count is None:
        size_result_count = 10
    if page is None:
        page = 1

    if query and (query_fields == "All" or query_fields is None):
        if query.upper().startswith("XENBASE:"):
            query = query.upper().replace("XENBASE:", "")
        q_norm = normalize_user_query(query)
        if q_norm.upper().startswith("AGRKB:"):
            query_fields = "Curie"
        elif ':' in q_norm:
            # Route xref-style queries to the dedicated cross_reference lookup. The
            # accepted prefixes are the MOD abbreviations, the common publication
            # prefixes, and every distinct cross_reference curie_prefix in the DB
            # (GEO, PDB, ArrayExpress, ...), so a paper can be found by any of its
            # cross-reference ids rather than only a hardcoded handful.
            curie_prefix_list = {p.upper() for p in get_mod_abbreviations()}
            curie_prefix_list.update({"PMID", "PMCID", "DOI"})
            curie_prefix_list.update({p.upper() for p in get_cross_reference_curie_prefixes()})

            query_prefix = q_norm.split(':', 1)[0]
            if query_prefix.upper() in curie_prefix_list:
                query_fields = "Xref"
        else:
            if looks_like_xref_id_without_prefix(q_norm):
                query_fields = "Xref"

    author_filter = (author_filter or "").strip() or None
    author_exact_token_for_boost = None
    uses_rescore = False
    field_match_functions = None

    # Default recency order. An explicit "asc"/"desc" means the user picked
    # "Oldest first"/"Newest first" and expects chronological ordering, not
    # relevance ordering with date as a tie-breaker; None/"relevance" keeps
    # score-first ordering with recency only breaking score ties.
    explicit_date_sort = sort_by_published_date_order in ("asc", "desc")
    # "asc" only when explicitly requested; "desc" covers both the explicit case
    # and the default recency tie-break. (Comparing against the literal keeps
    # `order` a plain str for mypy, which can't narrow through the flag above.)
    order = "asc" if sort_by_published_date_order == "asc" else "desc"

    # Pagination
    from_entry = (page - 1) * size_result_count

    es_host = config.ELASTICSEARCH_HOST
    es = Elasticsearch(
        hosts=es_host + ":" + config.ELASTICSEARCH_PORT,
        timeout=30,  # Increased timeout from default 10s to 30s
        max_retries=3,  # Add retries for resilience
        retry_on_timeout=True
    )

    # Base request body
    es_body: Dict[str, Any] = {
        "query": {"bool": {"must": [], "should": [], "filter": {"bool": {}}}},
        "fields": ["language.keyword"],
        "highlight": {
            "require_field_match": False,
            "fields": [
                # the whole title, not a fragment cut off before the end
                {"title": {"type": "unified", "number_of_fragments": 0}},
                {"abstract": {"type": "unified"}},
                {"keywords": {"type": "unified"}},
                {"citation": {"type": "unified"}},
                {"resource_title": {"type": "unified"}},
                {"authors.name": {"type": "unified"}},
                {"authors.orcid": {"type": "unified"}},
                {"mesh_terms.heading_term": {"type": "unified"}}
            ]
        },
        "aggregations": {
            "language.keyword": {
                "terms": {
                    "field": "language.keyword",
                    "min_doc_count": 0,
                    "size": facets_limits.get("language.keyword", 10)
                }
            },
            "mod_reference_types.keyword": {
                "terms": {
                    "field": "mod_reference_types.keyword",
                    "size": facets_limits.get("mod_reference_types.keyword", 10)
                }
            },
            "pubmed_types.keyword": {
                "terms": {
                    "field": "pubmed_types.keyword",
                    "size": facets_limits.get("pubmed_types.keyword", 10)
                }
            },
            "category.keyword": {
                "terms": {
                    "field": "category.keyword",
                    "size": facets_limits.get("category.keyword", 10)
                }
            },
            "pubmed_publication_status.keyword": {
                "terms": {
                    "field": "pubmed_publication_status.keyword",
                    "min_doc_count": 0,
                    "size": facets_limits.get("pubmed_publication_status.keyword", 10)
                }
            },
            "retraction_status.keyword": {
                "terms": {
                    "field": "retraction_status",
                    "min_doc_count": 0,
                    "size": facets_limits.get("retraction_status.keyword", 10)
                }
            },
            "resource_id.keyword": {
                "terms": {
                    "field": "resource_id.keyword",
                    # references without a resource are indexed as '__EMPTY__'
                    "exclude": [RESOURCE_EMPTY_SENTINEL],
                    "size": facets_limits.get("resource_id.keyword", 10)
                }
            },
            "can_display_image": {
                "terms": {
                    "field": "can_display_image",
                    "min_doc_count": 0,
                    "size": 2
                }
            },
            "has_image": {
                "filters": {
                    "filters": {
                        "true": {"range": {"image_count": {"gt": 0}}},
                        "false": {"range": {"image_count": {"lte": 0}}}
                    }
                }
            },
            "mods_in_corpus.keyword": {
                "terms": {
                    "field": "mods_in_corpus.keyword",
                    "min_doc_count": 0,
                    "size": facets_limits.get("mods_in_corpus.keyword", 10)
                }
            },
            "mods_needs_review.keyword": {
                "terms": {
                    "field": "mods_needs_review.keyword",
                    "min_doc_count": 0,
                    "size": facets_limits.get("mods_needs_review.keyword", 10)
                }
            },
            "mods_in_corpus_or_needs_review.keyword": {
                "terms": {
                    "field": "mods_in_corpus_or_needs_review.keyword",
                    "min_doc_count": 0,
                    "size": facets_limits.get("mods_in_corpus_or_needs_review.keyword", 10)
                }
            },
            "authors.name.keyword": {
                "nested": {"path": "authors"},
                "aggs": {
                    "terms": {
                        "terms": {
                            "field": "authors.name.keyword",
                            "size": facets_limits.get("authors.name.keyword", 10)
                        }
                    }
                }
            },
            "workflow_tags": {
                "nested": {"path": "workflow_tags"},
                "aggs": {
                    "by_mod_abbreviation": {
                        "terms": {
                            "field": "workflow_tags.mod_abbreviation",
                            "min_doc_count": 0,
                            "size": 100
                        },
                        "aggs": {
                            "workflow_tag_ids": {
                                "terms": {
                                    "field": "workflow_tags.workflow_tag_id.keyword",
                                    "min_doc_count": 0,
                                    # Can be raised (SCRUM-6398), never lowered
                                    # below 100 (SCRUM-6583).
                                    "size": get_workflow_tag_ids_agg_size(facets_limits)
                                },
                                "aggs": {"reverse_docs": {"reverse_nested": {}}}
                            }
                        }
                    }
                }
            },
            "indexing_priorities": {
                "nested": {"path": "indexing_priorities"},
                "aggs": {
                    "by_mod_abbreviation": {
                        "terms": {
                            "field": "indexing_priorities.mod_abbreviation",
                            "min_doc_count": 0,
                            "size": 100
                        },
                        "aggs": {
                            "predicted": {
                                "terms": {
                                    "field": "indexing_priorities.predicted_indexing_priority",
                                    "min_doc_count": 0,
                                    "size": 100
                                },
                                "aggs": {"reverse_docs": {"reverse_nested": {}}}
                            },
                            "curator": {
                                "terms": {
                                    "field": "indexing_priorities.curator_indexing_priority",
                                    "min_doc_count": 0,
                                    "size": 100
                                },
                                "aggs": {"reverse_docs": {"reverse_nested": {}}}
                            }
                        }
                    }
                }
            }
        },
        "from": from_entry,
        "size": size_result_count,
        "track_total_hits": True
    }

    # Determine if this is a text-based search that should get recency boosting
    is_text_search = bool(query or author_filter or query_fields in {
        "All", "Title", "Abstract", "Keyword", "Citation"
    })

    ensure_structure(es_body)

    # set tet_data_providers & wft_mod_abbreviations
    if facets_values is None:
        facets_values = {}
    tet_data_providers = list(set(
        facets_values.get("mods_in_corpus.keyword", []) +
        facets_values.get("mods_needs_review.keyword", []) +
        facets_values.get("mods_in_corpus_or_needs_review.keyword", [])
    ))
    if len(tet_data_providers) == 0:
        tet_data_providers = get_mod_abbreviations()
    wft_mod_abbreviations = [dp.upper() for dp in tet_data_providers]

    # search papers by TET
    tet_facets = {}
    has_tet_advanced = False
    if tet_advanced_query:
        # Advanced Topic query builder (SCRUM-6228): an AND/OR tree over TET
        # sub-facets replaces the flat facet path when present. Facet count
        # aggregations can't reflect an arbitrary boolean tree, so they run
        # unfiltered by the tree (counts are not tree-scoped in advanced mode).
        # The tree may also carry workflow-tag leaves (SCRUM-6398), which are
        # scoped to the corpus/MOD selection like the flat workflow facet path.
        has_tet_advanced = add_tet_advanced_query(es_body, tet_advanced_query, wft_mod_abbreviations)
    elif tet_nested_facets_values and (
        "tet_facets_values" in tet_nested_facets_values
        or "tet_facets_negative_values" in tet_nested_facets_values
    ):
        tet_facets = add_tet_facets_values(
            es_body,
            tet_nested_facets_values,
            tet_nested_facets_values.get("apply_to_single_tag", False),
        )
    apply_all_tags_tet_aggregations(es_body, tet_facets, facets_limits, tet_data_providers)

    # If only facets are requested, short-circuit
    if return_facets_only:
        es_body.pop("query", None)
        es_body["size"] = 0
        res = es.search(index=config.ELASTICSEARCH_INDEX, body=es_body)
        return process_search_results(res, wft_mod_abbreviations)

    # --------------------------- Query building ---------------------------

    # 0) Full text only (SCRUM-7110): the text is looked for in the papers' full
    # text and supplements, never in their metadata; ranked by full-text score.
    # (Sentence scope has already cleared query: its sentences pick the papers.)
    if query and query_fields == fulltext_search_crud.FULLTEXT_FIELD:
        fulltext_curies = fulltext_search_crud.paper_scope_curies(fulltext_plan) if fulltext_plan else []
        # nothing in the metadata matched, so there is nothing to highlight there;
        # and a highlighter given the curie list fails (automaton over its limit)
        es_body.pop("highlight", None)
        if fulltext_curies:
            es_body["query"]["bool"].setdefault("must", []).append({"terms": {"curie.keyword": fulltext_curies}})
            # paper_scope_curies lists the best first
            es_body["query"]["bool"].setdefault("should", []).extend(fulltext_search_crud.rank_boost_clauses(
                {curie: float(len(fulltext_curies) - i) for i, curie in enumerate(fulltext_curies)}))
            es_body["query"]["bool"]["minimum_should_match"] = 0
        else:
            es_body["query"]["bool"].setdefault("must", []).append({"match_none": {}})

    # 1) ALL fields (or None)
    elif query and (query_fields == "All" or query_fields is None):
        q_raw = (query or "").strip()
        q_norm = normalize_user_query(q_raw)
        q_free = strip_orcid_prefix_for_free_text(q_norm)

        # Build the standard multi-field query bundle
        bundle = build_all_text_query(q_free, size_result_count, include_id_author_helpers=True)
        for m in bundle["must"]:
            es_body["query"]["bool"]["must"].append(m)
        if bundle.get("should"):
            es_body["query"]["bool"]["should"].extend(bundle["should"])
            es_body["query"]["bool"]["minimum_should_match"] = 0
        if bundle.get("rescore"):
            es_body["rescore"] = bundle["rescore"]
        uses_rescore = bool(bundle.get("uses_rescore"))
        field_match_functions = bundle.get("field_match_functions")

        # ORCID support
        core = extract_orcid_core(q_raw)
        if core:
            es_body["query"]["bool"]["should"].append(nested_orcid_exact(core))

        # ---------------------------
        # Content-gate filter: drop queries that are just stopwords
        # ---------------------------
        cg = build_content_gate_filter(q_free)   # from search_ranking.py
        if fulltext_plan is not None and fulltext_plan.scope == fulltext_search_crud.SCOPE_FULLTEXT:
            # papers whose full text has the words also match, with a lower boost,
            # and pass the content gate (which only looks at title/abstract/...)
            fulltext_curies = fulltext_search_crud.paper_scope_curies(fulltext_plan)
            if fulltext_curies:
                in_fulltext = {"terms": {"curie.keyword": fulltext_curies}}
                text_match = es_body["query"]["bool"]["must"]
                # highlight the title/abstract matches only: a highlighter given the
                # curie list turns it into an automaton far over its size limit
                es_body["highlight"]["highlight_query"] = {"bool": {"must": copy.deepcopy(text_match)}}
                es_body["query"]["bool"]["must"] = [{"bool": {"should": [
                    {"bool": {"must": text_match}},
                    {"constant_score": {"filter": in_fulltext, "boost": fulltext_search_crud.PAPER_SCOPE_BOOST}},
                ], "minimum_should_match": 1}}]
                if cg:
                    cg = {"bool": {"should": [cg, in_fulltext], "minimum_should_match": 1}}
        if cg:
            ensure_structure(es_body)  # guarantees filter.bool.must exists
            es_body["query"]["bool"]["filter"]["bool"]["must"].append(cg)

    # 2) Single-field text: Title / Abstract / Keyword / Citation
    elif query and query_fields in TEXT_FIELDS:
        qn = normalize_user_query(query)
        add_simple_text_field_query(es_body, TEXT_FIELDS[query_fields], qn, partial_match)
        
    # 3) Author search
    elif query and query_fields == "Author":
        q = (query or "").strip()
        is_quoted = len(q) >= 2 and q[0] == '"' and q[-1] == '"'
        phrase = q[1:-1].strip() if is_quoted else q

        # ORCID typed into the author box -> considered a "near" signal
        core = extract_orcid_core(query)
        orcid_clause = nested_orcid_exact(core) if core else None

        # Build the author function_score clause and attach it as a MUST under the outer bool
        ensure_structure(es_body)
        es_body["query"]["bool"].setdefault("must", [])
        es_body["query"]["bool"]["must"].append(
            build_author_bucket_function_score(
                phrase,
                is_full_name=(is_quoted or " " in phrase),
                partial_match=partial_match,
                orcid_nested_clause=orcid_clause,
            )
        )

        # Sorting: exact bucket first, then base_sort inside each bucket
        es_body["sort"] = author_bucket_sort(order)

        # We’re not using rescore or generic recency boosting in this author mode
        uses_rescore = False
        author_bucket_mode = True

    # 4) ORCID
    elif query and query_fields == "ORCID":
        core = extract_orcid_core(query)
        if core:
            es_body["query"]["bool"]["must"].append(nested_orcid_exact(core))
        else:
            es_body["query"]["bool"].setdefault("must", []).append({"match_none": {}})

    # 5) Alliance Curie
    elif query and query_fields == "Curie":
        es_body["query"]["bool"]["must"].append({"wildcard": {"curie.keyword": f"*{query}"}})

    # 6) Cross Reference
    elif query and query_fields == "Xref":
        es_body["query"]["bool"]["must"].append(
            {"wildcard": {"cross_references.curie.keyword": f"*{query}"}}
        )

    # Facets (positive)
    if facets_values:
        for facet_field, facet_list_values in facets_values.items():
            if "must" not in es_body["query"]["bool"]["filter"]["bool"]:
                es_body["query"]["bool"]["filter"]["bool"]["must"] = []

            if facet_field in WORKFLOW_FACETS:
                # workflow tags are nested
                if len(facet_list_values) > 1:
                    for tag in facet_list_values:
                        nested_query = {
                            "nested": {
                                "path": "workflow_tags",
                                "query": {
                                    "bool": {
                                        "must": [
                                            {"terms": {"workflow_tags.mod_abbreviation": wft_mod_abbreviations}},
                                            {"term": {"workflow_tags.workflow_tag_id.keyword": tag}}
                                        ]
                                    }
                                }
                            }
                        }
                        es_body["query"]["bool"]["filter"]["bool"]["must"].append(nested_query)
                else:
                    nested_query = {
                        "nested": {
                            "path": "workflow_tags",
                            "query": {
                                "bool": {
                                    "must": [
                                        {"terms": {"workflow_tags.mod_abbreviation": wft_mod_abbreviations}},
                                        {"term": {"workflow_tags.workflow_tag_id.keyword": facet_list_values[0]}}
                                    ]
                                }
                            }
                        }
                    }
                    es_body["query"]["bool"]["filter"]["bool"]["must"].append(nested_query)

            elif facet_field in CURATION_CLASSIFICATION_TAG_FACETS:
                # curation classification tags are nested in indexing_priorities
                path = "indexing_priorities"
                if facet_field == "predicted_indexing_priority":
                    field = "indexing_priorities.predicted_indexing_priority"
                else:  # indexing_priority
                    field = "indexing_priorities.curator_indexing_priority"

                for tag in facet_list_values:
                    nested_query = {
                        "nested": {
                            "path": path,
                            "query": {
                                "bool": {
                                    "must": [
                                        {"terms": {f"{path}.mod_abbreviation": wft_mod_abbreviations}},
                                        {"term": {field: tag}}
                                    ]
                                }
                            }
                        }
                    }
                    es_body["query"]["bool"]["filter"]["bool"]["must"].append(nested_query)

            elif facet_field == "has_image":
                # image_count-derived boolean facet: "true" => figures uploaded (image_count > 0)
                should: List[Dict[str, Any]] = []
                for facet_value in facet_list_values:
                    if str(facet_value).lower() == "true":
                        should.append({"range": {"image_count": {"gt": 0}}})
                    else:
                        should.append({"range": {"image_count": {"lte": 0}}})
                es_body["query"]["bool"]["filter"]["bool"]["must"].append(
                    {"bool": {"should": should, "minimum_should_match": 1}}
                )

            else:
                if facet_field == "authors.name.keyword":
                    for facet_value in facet_list_values:
                        es_body["query"]["bool"]["filter"]["bool"]["must"].append({
                            "nested": {
                                "path": "authors",
                                "query": {"term": {facet_field: facet_value}}
                            }
                        })
                else:
                    # Map facet field to actual ES field (retraction_status is keyword type, no .keyword suffix)
                    es_field = "retraction_status" if facet_field == "retraction_status.keyword" else facet_field
                    # Bundle multiple values under a single bool.must for this field
                    group: Dict[str, Any] = {"bool": {"must": []}}
                    for facet_value in facet_list_values:
                        group["bool"]["must"].append({"term": {es_field: facet_value}})
                    es_body["query"]["bool"]["filter"]["bool"]["must"].append(group)

    # Facets (negative)
    if negated_facets_values:
        for facet_field, facet_list_values in negated_facets_values.items():
            if "must_not" not in es_body["query"]["bool"]["filter"]["bool"]:
                es_body["query"]["bool"]["filter"]["bool"]["must_not"] = []

            if facet_field == "authors.name.keyword":
                for facet_value in facet_list_values:
                    es_body["query"]["bool"]["filter"]["bool"]["must_not"].append({
                        "nested": {
                            "path": "authors",
                            "query": {"term": {facet_field: facet_value}}
                        }
                    })
            elif facet_field in CURATION_CLASSIFICATION_TAG_FACETS:
                path = "indexing_priorities"
                if facet_field == "predicted_indexing_priority":
                    field = "indexing_priorities.predicted_indexing_priority"
                else:  # indexing_priority
                    field = "indexing_priorities.curator_indexing_priority"

                for facet_value in facet_list_values:
                    es_body["query"]["bool"]["filter"]["bool"]["must_not"].append({
                        "nested": {
                            "path": path,
                            "query": {
                                "bool": {
                                    "must": [
                                        {"terms": {f"{path}.mod_abbreviation": wft_mod_abbreviations}},
                                        {"term": {field: facet_value}}
                                    ]
                                }
                            }
                        }
                    })
            elif facet_field == "has_image":
                for facet_value in facet_list_values:
                    if str(facet_value).lower() == "true":
                        es_body["query"]["bool"]["filter"]["bool"]["must_not"].append(
                            {"range": {"image_count": {"gt": 0}}}
                        )
                    else:
                        es_body["query"]["bool"]["filter"]["bool"]["must_not"].append(
                            {"range": {"image_count": {"lte": 0}}}
                        )
            else:
                # Map facet field to actual ES field (retraction_status is keyword type, no .keyword suffix)
                es_field = "retraction_status" if facet_field == "retraction_status.keyword" else facet_field
                for facet_value in facet_list_values:
                    es_body["query"]["bool"]["filter"]["bool"]["must_not"].append({"term": {es_field: facet_value}})

    # Date ranges
    date_range = apply_all_date_filters(
        es_body,
        date_pubmed_modified=date_pubmed_modified,
        date_pubmed_arrive=date_pubmed_arrive,
        date_published=date_published,
        date_created=date_created,
    )

    # Remove empty filter if no facets/dates were added. A standalone confidence level /
    # data context / source method / SEA exclusion adds a top-level must_not nested clause,
    # so keep the filter in that case.
    has_tet_whole_ref_negation = bool(
        tet_nested_facets_values
        and tet_nested_facets_values.get("tet_facets_negative_values")
        and any(
            tet_nested_facets_values["tet_facets_negative_values"][0].get(k)
            for k in TET_TOPIC_SCOPED_NEGATION_FIELDS + (
                "topic_entity_tags.source_method.keyword",
                "topic_entity_tags.source_evidence_assertion.keyword",
            )
        )
    )
    if (not facets_values and not date_range and not negated_facets_values
            and not tet_facets and not has_tet_whole_ref_negation
            and not has_tet_advanced):
        es_body["query"]["bool"].pop("filter", None)

    # Additional author_filter (outside the query_fields switch)
    if author_filter:
        name = (author_filter or "").strip()
        if name:
            shoulds = [nested_author_name_match_any(name)]  # no boost
            shoulds.append({
                "nested": {
                    "path": "authors",
                    "query": {"term": {"authors.name.keyword": name}},
                    "score_mode": "max",
                }
            })
            core = extract_orcid_core(name)
            if core:
                shoulds.append(nested_orcid_exact(core))

            es_body["query"]["bool"]["must"].append({"bool": {"should": shoulds, "minimum_should_match": 1}})

    # --------------------------- Scoring + Sorting policy ---------------------------

    if sort:
        es_body["sort"] = sort
    else:
        # If we’re in the special Author bucket mode, we already set the sort
        if locals().get("author_bucket_mode"):
            pass  # keep author-specific sort, no recency function_score
        else:
            apply_scoring_and_sort(
                es_body,
                is_text_search=is_text_search,
                uses_rescore=uses_rescore,
                order=order,
                explicit_date_sort=explicit_date_sort,
                field_match_functions=field_match_functions,
            )

    sentence_candidates: Dict[str, int] = {}
    if fulltext_plan is not None and fulltext_plan.scope == fulltext_search_crud.SCOPE_SENTENCE:
        sentence_candidates = _apply_sentence_scope(
            es, es_body, fulltext_plan, rank_by_matches=not (sort or explicit_date_sort))

    # Execute
    res = es.search(index=config.ELASTICSEARCH_INDEX, body=es_body)
    formatted_results = process_search_results(res, wft_mod_abbreviations)
    if fulltext_plan is not None:
        _add_fulltext_passages(formatted_results, fulltext_plan, sentence_candidates, include_fulltext_passages)
    return formatted_results


# Sentence scope: when the paper filters leave more papers than one curie filter
# holds but at most this many, they are listed and intersected with the
# full-text matches in the app instead.
SENTENCE_SCOPE_MAX_FILTER_SET = 400000


def _curies_passing(es, filter_query: Dict[str, Any], count: int) -> Set[str]:
    """Curies (uppercase) of the reference index papers matching filter_query.
    A terms aggregation split into partitions of under 60k terms, requested in
    parallel: much faster than a scroll or a paged composite aggregation."""
    partitions = max(1, -(-count * 12 // 10 // fulltext_search_crud.SENTENCE_SCOPE_MAX_PAPERS))

    def partition(number: int) -> List[str]:
        res = es.search(index=config.ELASTICSEARCH_INDEX, body={
            "query": filter_query, "size": 0,
            "aggs": {"curies": {"terms": {
                "field": "curie.keyword", "size": fulltext_search_crud.SENTENCE_SCOPE_MAX_PAPERS,
                "include": {"partition": number, "num_partitions": partitions}}}}})
        return [bucket["key"].upper() for bucket in res["aggregations"]["curies"]["buckets"]]

    curies: Set[str] = set()
    with ThreadPoolExecutor(max_workers=min(partitions, 6)) as pool:
        for part in pool.map(partition, range(partitions)):
            curies.update(part)
    return curies


def _apply_sentence_scope(es, es_body: Dict[str, Any], plan, rank_by_matches: bool = True) -> Dict[str, int]:
    """Restrict the reference search to the papers with a sentence meeting every
    sentence condition (SCRUM-7110) and, unless the user picked a sort, rank them
    by how many sentences match (most first, then newest). Returns
    {curie: reference_id} of the papers.

    The smaller side goes first: when the paper filters (facets, advanced-search
    tags, dates) leave at most SENTENCE_SCOPE_MAX_PAPERS papers, only their full
    text is searched; when they leave up to SENTENCE_SCOPE_MAX_FILTER_SET, the
    full-text matches are intersected with them; otherwise (practically no
    filter) the full text is searched first, capped, and the filters are applied
    to what it finds."""
    started = perf_counter()
    max_papers = fulltext_search_crud.SENTENCE_SCOPE_MAX_PAPERS
    # only which papers pass matters here, so no scoring (the query may carry
    # recency and field-match scoring functions)
    filter_query = {"constant_score": {"filter": copy.deepcopy(es_body["query"])}}
    passing_filters = es.count(index=config.ELASTICSEARCH_INDEX, body={"query": filter_query})["count"]
    plan.info["papers_passing_filters"] = passing_filters
    restrict = None
    filter_set = None
    if passing_filters <= max_papers:
        # A terms aggregation lists the papers about 10 times faster than a scroll
        # (1.2 s vs 12 s for 47k papers on dev); max_papers stays under the
        # default search.max_buckets (65,535). curie.keyword is normalized
        # (lowercase) in the reference index; curies are uppercase in the full-text index.
        res = es.search(index=config.ELASTICSEARCH_INDEX, body={
            "query": filter_query, "size": 0,
            "aggs": {"curies": {"terms": {"field": "curie.keyword", "size": max_papers}}}})
        restrict = [bucket["key"].upper() for bucket in res["aggregations"]["curies"]["buckets"]]
        plan.info["filters_first"] = True
    elif passing_filters <= SENTENCE_SCOPE_MAX_FILTER_SET:
        # Too many papers for one curie filter, but the filters still narrow the
        # search: list them (paged) and keep the full-text matches among them, so
        # nothing is lost to a cap taken before the filters.
        listed = perf_counter()
        filter_set = _curies_passing(es, filter_query, passing_filters)
        plan.info["filters_intersected"] = True
        plan.info["filters_list_ms"] = int((perf_counter() - listed) * 1000)
    if filter_set is not None:
        # search only those papers' full text, one curie filter per chunk, in parallel
        searched = perf_counter()
        scored: Dict[str, Any] = {}
        ordered = sorted(filter_set)
        chunks = [ordered[i:i + max_papers] for i in range(0, len(ordered), max_papers)]
        with ThreadPoolExecutor(max_workers=min(len(chunks), 6) or 1) as pool:
            for part in pool.map(lambda chunk: fulltext_search_crud.sentence_scope_candidates(
                    plan, restrict_curies=chunk, with_scores=not plan.categories,
                    max_papers=fulltext_search_crud.SENTENCE_SCOPE_MAX_CANDIDATES), chunks):
                scored.update(part)
        plan.info["candidate_papers"] = len(scored)
        plan.info["candidates_ms"] = int((perf_counter() - searched) * 1000)
    else:
        scored = fulltext_search_crud.sentence_scope_candidates(
            plan, restrict_curies=restrict, with_scores=not plan.categories,
            max_papers=fulltext_search_crud.SENTENCE_SCOPE_MAX_CANDIDATES
            if restrict is None and plan.categories else max_papers)
    candidates = {curie: ref_id for curie, (ref_id, _) in scored.items()}
    # the full-text score grows with the number of matching sentences
    rank_values: Dict[str, float] = {curie: score for curie, (_, score) in scored.items()}
    if candidates and plan.categories:
        with SessionLocal() as db:
            verified = fulltext_search_crud.matching_passages(
                db, plan, list(candidates.values()), limit=0,
                # candidates that passed the tag filters nearly all have tags
                prefetch_sentences=restrict is not None or filter_set is not None)
        candidates = {c: r for c, r in candidates.items() if r in verified}
        # here the exact number of matching sentences is known
        rank_values = {c: float(verified[r]["count"]) for c, r in candidates.items()}
        plan.info["verified_papers"] = len(candidates)
    if len(candidates) > max_papers:
        # more papers than one curie filter can hold: keep the ones with most matches
        keep = sorted(candidates, key=lambda c: rank_values[c], reverse=True)[:max_papers]
        candidates = {c: candidates[c] for c in keep}
        plan.info["truncated"] = True
    plan.info["sentence_scope_ms"] = int((perf_counter() - started) * 1000)
    plan.info["ranked_by"] = ("matching sentences" if plan.categories else "full-text score") \
        if rank_by_matches else "requested sort"
    # No text is matched against title/abstract in this scope, so there is nothing
    # to highlight there; and a highlighter given the curie list below turns it
    # into an automaton far over its size limit (failed at 60k curies).
    es_body.pop("highlight", None)
    # the query may already be wrapped for scoring, so wrap it again; the filters
    # in it still apply to papers found full-text first
    wrapped: Dict[str, Any] = {"bool": {"must": [es_body["query"]], "filter": [
        {"terms": {"curie.keyword": list(candidates)}} if candidates else {"match_none": {}}]}}
    if rank_by_matches and candidates:
        wrapped["bool"]["should"] = fulltext_search_crud.rank_boost_clauses(
            {c: rank_values[c] for c in candidates})
        es_body["sort"] = [
            {"_score": {"order": "desc"}},
            {"date_published_start": {"order": "desc", "missing": "_last"}},
            {"date_created": {"order": "desc", "missing": "_last"}},
            {"curie.keyword": {"order": "asc"}},
        ]
        es_body.pop("rescore", None)
    es_body["query"] = wrapped
    return candidates


def _describe_categories(categories) -> List[Dict[str, Any]]:
    """Entity type / topic conditions with their ATP names and the class of their
    highlights in the passages, for the search summary."""
    curies = sorted({c.entity_type for c in categories if c.entity_type} | {t for c in categories for t in c.topics})
    try:
        names = get_map_ateam_curies_to_names("atpterm", curies) if curies else {}
    except Exception:  # names are cosmetic: never fail the search for them
        names = {}
    return [{"entity_type": c.entity_type, "entity_type_name": names.get(c.entity_type or "", c.entity_type),
             "topics": c.topics, "topic_names": [names.get(t, t) for t in c.topics],
             "css_class": fulltext_search_crud.category_class(i)} for i, c in enumerate(categories)]


def _add_fulltext_passages(results: Dict[str, Any], plan, sentence_candidates: Dict[str, int],
                           include_passages: bool) -> None:
    """Matching full-text sentences under each hit of the page, for signed-in users
    only (copyright), plus how the full-text part of the search went."""
    started = perf_counter()
    hits = results.get("hits", [])
    if include_passages and hits:
        if plan.scope == fulltext_search_crud.SCOPE_SENTENCE:
            ref_ids = [sentence_candidates[h["curie"]] for h in hits if h["curie"] in sentence_candidates]
            with SessionLocal() as db:
                found = fulltext_search_crud.matching_passages(db, plan, ref_ids)
            for hit in hits:
                match = found.get(sentence_candidates.get(hit["curie"], -1))
                hit["fulltext_passages"] = match["passages"] if match else []
                hit["fulltext_sentence_count"] = match["count"] if match else 0
        else:
            found_by_curie = fulltext_search_crud.paper_scope_passages([h["curie"] for h in hits], plan)
            for hit in hits:
                hit["fulltext_passages"] = found_by_curie.get(hit["curie"], [])
    plan.info["passages_ms"] = int((perf_counter() - started) * 1000)
    results["fulltext"] = {"scope": plan.scope, "keywords": plan.keywords,
                           "sources": [s for s, f in fulltext_search_crud.SOURCE_FIELDS.items() if f in plan.fields],
                           "entities": [{"entity_type": c.entity_type, "entities": c.entities, "names": c.names}
                                        for c in plan.specific],
                           "entity_types": [c.entity_type for c in plan.categories if c.entity_type],
                           "categories": _describe_categories(plan.categories),
                           **plan.info}


# --------------------------- Results shaping ---------------------------

def sort_authors_by_order(authors):
    """
    Return authors sorted by author_order so hits match the database author order.
    The sort_authors_by_order ingest pipeline already stores the array sorted; this
    keeps results correct for documents indexed before the pipeline existed. Authors
    without a parseable author_order sort last, preserving their relative order.
    """
    def order_key(author):
        try:
            return (0, int(author.get("author_order")))
        except (TypeError, ValueError):
            return (1, 0)
    return sorted(authors or [], key=order_key)


def extract_large_scale_tags(source):
    """The synthetic summary tags the indexer mints for over-threshold
    per-source (reference, entity_type, topic) groups (SCRUM-6614): entity is
    null, large_scale_tag is 'true' and entity_count carries the collapsed
    group size. Normal tags omit the field entirely.

    _source normally holds a flat tag list (the sort_authors_by_order default
    pipeline flattens it at index time), but the ksql pipeline emits the field
    as an array of per-group arrays, so descend one level in case a document
    was indexed without the pipeline."""
    summaries = []
    for entry in source.get("topic_entity_tags") or []:
        for tag in (entry if isinstance(entry, list) else [entry]):
            if not isinstance(tag, dict) or tag.get("large_scale_tag") != "true":
                continue
            count = tag.get("entity_count")
            summaries.append({
                "topic": tag.get("topic"),
                "entity_type": tag.get("entity_type"),
                "entity_count": int(count) if str(count or "").isdigit() else None,
            })
    return summaries


def add_names_to_large_scale_tags(hits):
    """Resolve the ATP names for topic/entity_type on the hits'
    large_scale_tags with one batched A-team lookup across all hits."""
    curies = {value.upper()
              for hit in hits for tag in hit.get("large_scale_tags", [])
              for value in (tag.get("topic"), tag.get("entity_type"))
              if value and value.upper().startswith("ATP:")}
    if not curies:
        return
    name_map = get_map_ateam_curies_to_names(category="atpterm", curies=sorted(curies))
    for hit in hits:
        for tag in hit.get("large_scale_tags", []):
            for key in ("topic", "entity_type"):
                value = tag.get(key)
                if value:
                    tag[f"{key}_name"] = name_map.get(value.upper(), value)


def process_search_results(res, wft_mod_abbreviations):  # pragma: no cover
    hits = [{
        "curie": ref["_source"]["curie"],
        "citation": ref["_source"]["citation"],
        "resource_id": ref["_source"].get("resource_id"),
        "resource_title": ref["_source"].get("resource_title"),
        "title": ref["_source"]["title"],
        "date_published": ref["_source"]["date_published"],
        "date_published_start": ref["_source"]["date_published_start"],
        "date_published_end": ref["_source"]["date_published_end"],
        "date_created": ref["_source"]["date_created"],
        "abstract": ref["_source"]["abstract"],
        "cross_references": ref["_source"]["cross_references"],
        "workflow_tags": ref["_source"]["workflow_tags"],
        "mod_reference_types": ref["_source"]["mod_reference_types"],
        "language": ref["fields"]["language.keyword"],
        "authors": sort_authors_by_order(ref["_source"]["authors"]),
        "reference_emails": ref["_source"].get("reference_emails", []),
        "indexing_priorities": ref["_source"].get("indexing_priorities", []),
        "can_display_image": ref["_source"].get("can_display_image", False),
        "image_count": ref["_source"].get("image_count", 0),
        "large_scale_tags": extract_large_scale_tags(ref["_source"]),
        "highlight": remap_highlights(ref.get("highlight", {}), ref["_source"])
    } for ref in res["hits"]["hits"]]
    add_names_to_large_scale_tags(hits)
    add_resource_titles_to_hits(hits)

    # extract topic entity tag aggregations.
    topic_aggs = process_topic_entity_tags_aggregations(res)

    # extract workflow tags aggregations.
    workflow_aggs = process_workflow_tags_aggregations(res, wft_mod_abbreviations)

    # extract curation classification tags aggregations.
    curation_aggs = process_curation_classification_tags_aggregations(res, wft_mod_abbreviations)

    # merge processed aggs
    res["aggregations"].update(topic_aggs)
    res["aggregations"].update(workflow_aggs)
    res["aggregations"].update(curation_aggs)

    # unwrap nested authors agg to the expected shape
    agg = res["aggregations"].get("authors.name.keyword")
    if isinstance(agg, dict) and ("aggs" in agg or "terms" in agg):
        inner = agg.get("terms") if "terms" in agg else agg.get("aggs", {}).get("terms")
        if isinstance(inner, dict) and "buckets" in inner:
            res['aggregations']["authors.name.keyword"] = inner

    # add human-readable names to retraction_status aggregation
    retraction_status_agg = res["aggregations"].get("retraction_status.keyword")
    if retraction_status_agg:
        add_curie_to_name_values(retraction_status_agg)

    # label resource facet buckets (keyed by resource_id) with the resource title
    resource_agg = res["aggregations"].get("resource_id.keyword")
    if resource_agg:
        add_resource_titles_to_buckets(resource_agg)

    # normalize image facets to the standard terms-bucket shape (string true/false keys)
    can_display_agg = res["aggregations"].get("can_display_image")
    if can_display_agg and "buckets" in can_display_agg:
        for bucket in can_display_agg["buckets"]:
            if "key_as_string" in bucket:
                bucket["key"] = bucket["key_as_string"]

    has_image_agg = res["aggregations"].get("has_image")
    if has_image_agg and isinstance(has_image_agg.get("buckets"), dict):
        image_buckets = has_image_agg["buckets"]
        res["aggregations"]["has_image"] = {
            "buckets": [
                {"key": "true", "doc_count": image_buckets.get("true", {}).get("doc_count", 0)},
                {"key": "false", "doc_count": image_buckets.get("false", {}).get("doc_count", 0)},
            ]
        }

    return {
        "hits": hits,
        "aggregations": res["aggregations"],
        "return_count": res["hits"]["total"]["value"]
    }


def process_topic_entity_tags_aggregations(res):  # pragma: no cover
    """
    Post-process TET aggregations (topics, confidence, source methods, SEA)
    """
    aggregations = res['aggregations']
    scoped = aggregations.pop(TET_SCOPED_AGGREGATION, {}).get("filtered", {})
    facets = scoped.get(TET_FACETS_FILTER, scoped)
    sea_facets = scoped.get(TET_SEA_FACETS_FILTER, scoped)

    topics = facets.get("topics", {})
    confidence_levels = facets.get("confidence_levels", {})
    confidence_scores = facets.get("confidence_scores", {})
    source_methods = facets.get("source_methods", {})
    data_novelty = facets.get("data_novelty", {})
    data_context = facets.get("data_context", {})
    validation_by_professional_biocurator = facets.get("validation_by_professional_biocurator", {})

    large_scale = aggregations.pop("large_scale_tag_aggregation", {})
    large_scale_tag = large_scale.get(TET_FACETS_FILTER, large_scale).get("large_scale_tag", {})

    raw_sea = sea_facets.get("source_evidence_assertions", {})
    group_sea = sea_facets.get("source_evidence_assertion_groups", {})

    merged_buckets = {}
    for b in raw_sea.get("buckets", []):
        merged_buckets[b["key"]] = b
    for b in group_sea.get("buckets", []):
        merged_buckets[b["key"]] = b  # overwrite or add

    source_evidence_assertions = {
        "doc_count_error_upper_bound": 0,
        "sum_other_doc_count": 0,
        "buckets": list(merged_buckets.values()),
    }

    # add labels to ATP/ECO curies
    add_curie_to_name_values(topics)
    add_curie_to_name_values(source_evidence_assertions)
    add_curie_to_name_values(data_novelty)
    add_curie_to_name_values(data_context)

    # reorder SEA buckets to desired sequence
    desired_order = [
        "automated",
        "machine learning",
        "string matching",
        "manual",
        "author",
        "professional biocurator",
    ]
    buckets = source_evidence_assertions.get("buckets", [])
    by_name = {b.get("name"): b for b in buckets}
    source_evidence_assertions["buckets"] = [by_name[name] for name in desired_order if name in by_name]

    return {
        "topics": topics,
        "confidence_levels": confidence_levels,
        "confidence_scores" : confidence_scores,
        "source_methods": source_methods,
        "source_evidence_assertions": source_evidence_assertions,
        "data_novelty": data_novelty,
        "data_context": data_context,
        "validation_by_professional_biocurator": validation_by_professional_biocurator,
        "large_scale_tag": large_scale_tag,
    }


def process_workflow_tags_aggregations(res, wft_mod_abbreviations):  # pragma: no cover
    """
    Group workflow tag buckets by category and MOD, sum counts, label names.
    """
    workflow_tags_nested = res["aggregations"].get("workflow_tags", {})
    mod_buckets = workflow_tags_nested.get("by_mod_abbreviation", {}).get("buckets", [])

    mod_bucket_lookup: Dict[str, Dict[str, Dict[str, Any]]] = {}
    for mod_bucket in mod_buckets:
        mod_key = mod_bucket["key"]
        tag_buckets = mod_bucket.get("workflow_tag_ids", {}).get("buckets", [])
        mod_bucket_lookup[mod_key] = {bucket["key"].upper(): bucket for bucket in tag_buckets}

    atp_ids = {
        "file_workflow": get_atp_ids(file_workflow_root_ids),
        "reference_classification": get_atp_ids(reference_classification_root_ids),
        "entity_extraction": get_atp_ids(entity_extraction_root_ids),
        "manual_indexing": get_atp_ids(manual_indexing_root_ids),
        "curation_classification": get_atp_ids(curation_classification_root_ids),
        "abstract_classification": get_atp_ids(abstract_classification_root_ids),
        "community_curation": get_atp_ids(community_curation_classification_root_ids),
        "first_pass_curation": get_atp_ids(first_pass_curation_root_ids),
        "email_extraction": get_atp_ids(email_extraction_root_ids),
        "author_workflow": get_atp_ids(author_workflow_root_ids)
    }

    grouped_workflow_tags: Dict[str, Dict[str, Any]] = {category: {} for category in atp_ids}
    for category, id_list in atp_ids.items():
        for mod, bucket_lookup in mod_bucket_lookup.items():
            if mod.upper() not in wft_mod_abbreviations:
                continue
            for expected_id in id_list:
                expected_upper = expected_id.upper()
                if expected_upper in bucket_lookup:
                    bucket = bucket_lookup[expected_upper]
                    count = bucket.get("reverse_docs", {}).get("doc_count", bucket["doc_count"])
                    if expected_upper not in grouped_workflow_tags[category]:
                        grouped_workflow_tags[category][expected_upper] = {
                            "key": expected_upper,
                            "doc_count": 0,
                            "name": bucket.get("name", expected_upper)
                        }
                    grouped_workflow_tags[category][expected_upper]["doc_count"] += count

    final_workflow_aggs: Dict[str, Any] = {}
    for category, buckets_dict in grouped_workflow_tags.items():
        buckets_list = list(buckets_dict.values())
        filtered_buckets = [
            b for b in buckets_list
            if b.get("reverse_docs", {}).get("doc_count", b["doc_count"]) > 0
        ]
        sorted_buckets = sorted(
            filtered_buckets,
            key=lambda x: x.get("reverse_docs", {}).get("doc_count", x["doc_count"]),
            reverse=True
        )
        aggregated_result = {
            "doc_count_error_upper_bound": 0,
            "sum_other_doc_count": 0,
            "buckets": sorted_buckets
        }
        add_curie_to_name_values(aggregated_result)
        final_workflow_aggs[category] = aggregated_result

    res["aggregations"].pop("workflow_tags", None)
    return final_workflow_aggs


def process_curation_classification_tags_aggregations(res, wft_mod_abbreviations):  # pragma: no cover
    """
    Process the indexing_priorities aggregation into the curation classification
    tags facets.
    """
    result: Dict[str, Any] = {}

    # Process indexing_priorities
    ip_nested = res["aggregations"].get("indexing_priorities", {})
    mod_buckets = ip_nested.get("by_mod_abbreviation", {}).get("buckets", [])

    predicted_buckets: Dict[str, Dict[str, Any]] = {}
    curator_buckets: Dict[str, Dict[str, Any]] = {}

    for mod_bucket in mod_buckets:
        mod_key = mod_bucket["key"]
        if mod_key.upper() not in wft_mod_abbreviations:
            continue

        # Predicted indexing priority
        for bucket in mod_bucket.get("predicted", {}).get("buckets", []):
            key = bucket["key"].upper() if bucket["key"] else None
            if key:
                count = bucket.get("reverse_docs", {}).get("doc_count", bucket["doc_count"])
                if key not in predicted_buckets:
                    predicted_buckets[key] = {"key": key, "doc_count": 0}
                predicted_buckets[key]["doc_count"] += count

        # Curator indexing priority
        for bucket in mod_bucket.get("curator", {}).get("buckets", []):
            key = bucket["key"].upper() if bucket["key"] else None
            if key:
                count = bucket.get("reverse_docs", {}).get("doc_count", bucket["doc_count"])
                if key not in curator_buckets:
                    curator_buckets[key] = {"key": key, "doc_count": 0}
                curator_buckets[key]["doc_count"] += count

    predicted_filtered = [b for b in predicted_buckets.values() if b["doc_count"] > 0]
    predicted_result = {
        "doc_count_error_upper_bound": 0,
        "sum_other_doc_count": 0,
        "buckets": sorted(predicted_filtered, key=lambda x: x["doc_count"], reverse=True)
    }
    add_curie_to_name_values(predicted_result)
    result["predicted_indexing_priority"] = predicted_result

    curator_filtered = [b for b in curator_buckets.values() if b["doc_count"] > 0]
    curator_result = {
        "doc_count_error_upper_bound": 0,
        "sum_other_doc_count": 0,
        "buckets": sorted(curator_filtered, key=lambda x: x["doc_count"], reverse=True)
    }
    add_curie_to_name_values(curator_result)
    result["indexing_priority"] = curator_result

    # Clean up raw aggregations
    res["aggregations"].pop("indexing_priorities", None)

    return result


HIGHLIGHT_TAGS = re.compile(r"</?em>")
HIGHLIGHTED_WORD = re.compile(r"<em>(.*?)</em>")
# Abstracts and titles can hold HTML (e.g. "<p><strong>Purpose</strong>: ..."),
# which the highlighter treats as text: a fragment can start or end inside a
# tag ("p>Purpose"), and a whole <p> renders as a separate paragraph in the
# matching text. The source's tags are dropped, along with a piece of a tag cut
# off at either end of the fragment; the highlight's own <em> is kept. Only
# known tag names count, so text such as "G>A", "<LOD" or "p<0.05" stays. A cut
# off piece must also be lowercase, as the source HTML is in practice, so
# "A>G" or "P>0.05" at a fragment edge is not read as a tag; a whole <...> tag
# is a strong enough signal to match in any case.
HTML_TAG_NAMES = ("p", "br", "div", "li", "ul", "ol", "h1", "h2", "h3", "h4", "h5", "h6",
                  "tr", "td", "th", "table", "tbody", "thead", "blockquote", "strong", "b",
                  "i", "u", "sup", "sub", "span", "a", "font", "italic", "bold", "sc", "inf",
                  "monospace", "img", "small", "big")
# also namespaced MathML/XML tags ("mml:math", "ns0:sup")
HTML_TAG_NAME = r"(?:%s|[A-Za-z]\w*:[\w-]+)(?=[\s/>])" % "|".join(HTML_TAG_NAMES)
MARKUP_TAG = re.compile(r"</?%s[^<>]*>" % HTML_TAG_NAME, re.I)
# block tags separate words; inline ones (<strong>, <i>, <sup>, ...) do not
BLOCK_TAG = re.compile(r"</?(p|br|div|li|ul|ol|h[1-6]|tr|td|table|blockquote)\b[^<>]*>", re.I)
# An unquoted attribute value excludes quotes and "=", so each attribute can be
# read only one way (otherwise the regex backtracks exponentially, CodeQL).
LEADING_TAG_PIECE = re.compile(
    r"""^\s*/?%s(\s+[\w:-]+=("[^"]*"|'[^']*'|[^\s<>"'=]+))*(\s*/)?>""" % HTML_TAG_NAME)
TRAILING_TAG_PIECE = re.compile(r"</?(?P<name>[A-Za-z][\w:-]*)?(?P<rest>\s[^<>]*)?$")


def _strip_trailing_tag_piece(fragment):
    """Drop a tag cut off at the end of the fragment ("...congenital</stro").
    The cut can fall inside the tag name, so a name that starts a known tag
    name is enough; once the piece has more after the name ("<LOD in"), the
    name must be a whole tag name. A bare "<" or "</" at the very end goes."""
    match = TRAILING_TAG_PIECE.search(fragment)
    if not match:
        return fragment
    name = match.group("name") or ""
    if match.group("rest") is not None:
        is_tag = ":" in name or name in HTML_TAG_NAMES
    else:
        is_tag = not name or ":" in name or any(tag.startswith(name) for tag in HTML_TAG_NAMES)
    return fragment[:match.start()] if is_tag else fragment


def strip_markup(fragment):
    """A highlight fragment without the source text's own HTML (see MARKUP_TAG)."""
    fragment = LEADING_TAG_PIECE.sub("", fragment)
    fragment = _strip_trailing_tag_piece(fragment)
    fragment = MARKUP_TAG.sub("", BLOCK_TAG.sub(" ", fragment))
    return re.sub(r"\s+", " ", fragment).strip()


def best_mesh_headings(fragments):
    """The MeSH headings that match the most words of the query: for
    "Hirschsprung Disease" that is "Hirschsprung Disease", not also
    "Disease Models, Animal". Headings that each match one word, as for a
    one-word query, are all kept."""
    def matched_words(fragment):
        return len({word.lower() for word in HIGHLIGHTED_WORD.findall(fragment)})
    most = max((matched_words(f) for f in fragments), default=0)
    return [f for f in fragments if matched_words(f) == most]


def merge_highlight_fragments(fragments, source_text=None):
    """Tidy one field's highlight fragments for display.

    The unified highlighter cuts a sentence longer than the fragment size into
    pieces, so "PAICS mediates <em>DNA</em>" and "<em>damage</em> and ..." come
    back as two fragments of one run of text. Fragments are in document order,
    so a fragment that starts right where the previous one ended in
    ``source_text`` is joined back onto it. Repeated fragments are dropped: a
    MeSH heading is indexed once per qualifier, so "DNA Damage" can match
    several times.
    """
    merged = []
    previous_end = None
    for fragment in fragments:
        if fragment in merged:
            continue
        plain = HIGHLIGHT_TAGS.sub("", fragment)
        start = source_text.find(plain, previous_end or 0) if source_text else -1
        if merged and previous_end is not None and start >= previous_end \
                and not source_text[previous_end:start].strip():
            merged[-1] = merged[-1] + source_text[previous_end:start] + fragment
        else:
            merged.append(fragment)
        previous_end = start + len(plain) if start >= 0 else None
    return merged


def remap_highlights(highlights, source=None):  # pragma: no cover
    source = source or {}
    remapped = {}
    for key, value in highlights.items():
        new_key = key.replace("authors.name", "authors").replace("resource_title", "resource") \
            .replace("mesh_terms.heading_term", "mesh")
        source_text = source.get(key)
        merged = merge_highlight_fragments(value, source_text if isinstance(source_text, str) else None)
        fragments = []
        for fragment in (strip_markup(f) for f in merged):
            if fragment and fragment not in fragments:
                fragments.append(fragment)
        if new_key == "mesh":
            fragments = best_mesh_headings(fragments)
        if fragments:
            remapped[new_key] = fragments
    return remapped


# --------------------------- TET (nested) aggs & filters ---------------------------

# Excluded TET values that drop a reference only when the tag carrying them also
# matches the positive TET facet selection (see add_tet_facets_values).
TET_TOPIC_SCOPED_NEGATION_FIELDS = (
    "topic_entity_tags.confidence_level.keyword",
    "topic_entity_tags.data_context.keyword",
)


def add_tet_facets_values(es_body, tet_nested_facets_values, apply_to_single_tet):  # pragma: no cover
    tet_facet_values = defaultdict(list)
    levels = []

    if tet_nested_facets_values.get("tet_facets_negative_values"):
        negated = tet_nested_facets_values["tet_facets_negative_values"][0]
        if "must" not in es_body["query"]["bool"]["filter"]["bool"]:
            es_body["query"]["bool"]["filter"]["bool"]["must"] = []

        must_not_clauses = []

        # Confidence level exclusion: topic-scoped whole-reference semantics. Drop a reference
        # if it has a tag that matches the selected topic/entity AND carries an excluded
        # confidence level (e.g. NEG). The negated level is combined with the positive facet's
        # identity terms in ONE nested clause, so a NEG tag on a *different* topic does not
        # remove the reference. When no positive TET facet is selected the exclusion falls back
        # to any tag with the excluded level. (Previously this was a must_not *inside* the
        # positive nested query, which kept a reference as long as one matching tag was not NEG
        # -- letting through references that had a NEG tag for the selected topic.)
        # Data context exclusion (e.g. drop papers whose selected-topic tag is not
        # experimentally studied) is topic-scoped the same way.
        for field in TET_TOPIC_SCOPED_NEGATION_FIELDS:
            negated_values = negated.get(field, [])
            if not negated_values:
                continue
            level_term = {"terms": {field: negated_values}}
            scopes = [
                terms for terms in (
                    _positive_scope_terms(f)
                    for f in tet_nested_facets_values.get("tet_facets_values", [])
                ) if terms
            ] or [[]]
            for scope in scopes:
                must_not_clauses.append({
                    "nested": {
                        "path": "topic_entity_tags",
                        "query": {"bool": {"must": scope + [level_term]}},
                    }
                })

        # Source method / source evidence assertion exclusion: whole-reference semantics --
        # drop a reference if ANY of its topic_entity_tags matches an excluded value.
        source_negations = []
        for value in negated.get("topic_entity_tags.source_method.keyword", []):
            source_negations.append(("topic_entity_tags.source_method.keyword", value))
        for value in negated.get("topic_entity_tags.source_evidence_assertion.keyword", []):
            field = "topic_entity_tags.source_evidence_assertion.keyword"
            # Remap SEA group if needed (mirror the positive remap in add_nested_query)
            if value.upper() in ("ECO:0007669", "ECO:0006155"):
                field = "topic_entity_tags.source_evidence_assertion_group.keyword"
            source_negations.append((field, value))
        for field, value in source_negations:
            must_not_clauses.append({
                "nested": {
                    "path": "topic_entity_tags",
                    "query": {"bool": {"must": [{"term": {field: value}}]}},
                }
            })

        if must_not_clauses:
            if "must_not" not in es_body["query"]["bool"]["filter"]["bool"]:
                es_body["query"]["bool"]["filter"]["bool"]["must_not"] = []
            es_body["query"]["bool"]["filter"]["bool"]["must_not"].extend(must_not_clauses)

    for facet_name_value_dict in tet_nested_facets_values.get("tet_facets_values", []):
        add_nested_query(es_body, facet_name_value_dict, levels)
        if apply_to_single_tet:
            for facet_name, facet_value in facet_name_value_dict.items():
                key = facet_name.replace("topic_entity_tags.", "").replace(".keyword", "")
                tet_facet_values[key] = facet_value

    return tet_facet_values


def _positive_scope_terms(facet_name_values_dict):  # pragma: no cover
    """The tag-identity terms of a positive TET facet selection (topic / entity /
    source), used to scope a confidence-level exclusion to the same tag. The
    confidence_score range is skipped: it constrains which tags match positively,
    but a paper's negative tag should still remove it regardless of that slider."""
    terms = []
    for facet_name, facet_values in facet_name_values_dict.items():
        if facet_name == "topic_entity_tags.confidence_score":
            continue
        name = facet_name
        # Remap SEA group if needed (mirror the positive remap in add_nested_query)
        if name == "topic_entity_tags.source_evidence_assertion.keyword":
            vals = facet_values if isinstance(facet_values, (list, tuple)) else [facet_values]
            if any(str(v).upper() in ("ECO:0007669", "ECO:0006155") for v in vals):
                name = "topic_entity_tags.source_evidence_assertion_group.keyword"
        terms.append({"term": {name: facet_values}})
    return terms


def add_nested_query(es_body, facet_name_values_dict, levels):  # pragma: no cover
    must_conditions = []
    for facet_name, facet_values in facet_name_values_dict.items():
        # Remap SEA group if needed
        if facet_name == "topic_entity_tags.source_evidence_assertion.keyword":
            vals = facet_values if isinstance(facet_values, (list, tuple)) else [facet_values]
            if any(v.upper() in ("ECO:0007669", "ECO:0006155") for v in vals):
                facet_name = "topic_entity_tags.source_evidence_assertion_group.keyword"
        if facet_name == "topic_entity_tags.confidence_score":
            must_conditions.append({"range": {facet_name: {
                "gte": facet_values[0],
                "lte": facet_values[1]
            }}})
        else:
            must_conditions.append({"term": {facet_name: facet_values}})

    nested_query = {
        "nested": {
            "path": "topic_entity_tags",
            "query": {"bool": {"must": must_conditions, "must_not": levels}},
        }
    }
    es_body["query"]["bool"]["filter"]["bool"]["must"].append(nested_query)


# --------------------------- TET advanced query builder (SCRUM-6228) ---------------------------

# Source-evidence-assertion values that live under the grouped SEA field rather
# than the raw field (mirrors the remap in add_nested_query / _positive_scope_terms).
TET_SEA_GROUP_VALUES = ("ECO:0007669", "ECO:0006155")


def _tet_leaf_field(short_name, values):
    """Map a short TET sub-facet name (e.g. "topic", "source_method") to its
    Elasticsearch field, applying the source-evidence-assertion group remap used
    elsewhere in this module. ``confidence_score`` maps to the numeric field;
    ``has_data`` maps to the boolean ``negated`` field (no ``.keyword``)."""
    if short_name == "confidence_score":
        return "topic_entity_tags.confidence_score"
    if short_name == "has_data":
        # "Has data" is the human-facing view of a tag's boolean ``negated``
        # attribute (yes => negated False, no => negated True).
        return "topic_entity_tags.negated"
    field = f"topic_entity_tags.{short_name}.keyword"
    if short_name == "source_evidence_assertion":
        vals = values if isinstance(values, (list, tuple)) else [values]
        if any(str(v).upper() in TET_SEA_GROUP_VALUES for v in vals):
            field = "topic_entity_tags.source_evidence_assertion_group.keyword"
    return field


def _tet_leaf_nested_query(match, negate=False):
    """Build the nested query for one leaf condition: all listed sub-facets must
    co-occur on the SAME topic_entity_tags tag (bool.must); values within a
    sub-facet are OR-ed (terms). A ``confidence_score`` value of ``[lo, hi]``
    becomes a range. When ``negate`` is true the nested query is wrapped in a
    bool.must_not so the reference is dropped if any tag matches (whole-reference
    exclusion)."""
    must_conditions = []
    for short_name, values in match.items():
        field = _tet_leaf_field(short_name, values)
        if short_name == "confidence_score":
            must_conditions.append({"range": {field: {"gte": values[0], "lte": values[1]}}})
        elif short_name == "has_data":
            # Map the yes/no tokens to the boolean ``negated`` field, inverted:
            # yes => has data (negated False); no => no data (negated True).
            # Unknown tokens are ignored (no condition added).
            bool_values = []
            for value in values:
                token = str(value).strip().lower()
                if token in ("yes", "true", "has_data", "has data") and False not in bool_values:
                    bool_values.append(False)
                elif token in ("no", "false", "no_data", "no data") and True not in bool_values:
                    bool_values.append(True)
            if bool_values:
                must_conditions.append({"terms": {field: bool_values}})
        else:
            must_conditions.append({"terms": {field: values}})
    # No effective conditions (e.g. a has_data leaf with only unknown tokens) would
    # otherwise produce a match-all nested query; collapse it away instead.
    if not must_conditions:
        return None
    nested_query = {
        "nested": {
            "path": "topic_entity_tags",
            "query": {"bool": {"must": must_conditions}},
        }
    }
    if negate:
        return {"bool": {"must_not": [nested_query]}}
    return nested_query


def _wft_leaf_nested_query(match, negate=False, wft_mod_abbreviations=None):
    """Build the nested query for one workflow-tag leaf condition (SCRUM-6398).

    ``match`` carries ``{"workflow_tag_id": [ATP ids...]}``; values are OR-ed
    (terms). The tag must belong to one of ``wft_mod_abbreviations`` — the same
    corpus/MOD scoping the flat workflow facet path applies — when that list is
    given. When ``negate`` is true the nested query is wrapped in a bool.must_not
    so the reference is dropped if any of its workflow tags matches
    (whole-reference exclusion)."""
    values = [v for v in (match.get("workflow_tag_id") or []) if v]
    if not values:
        return None
    must_conditions: List[Dict[str, Any]] = []
    if wft_mod_abbreviations:
        must_conditions.append({"terms": {"workflow_tags.mod_abbreviation": wft_mod_abbreviations}})
    must_conditions.append({"terms": {"workflow_tags.workflow_tag_id.keyword": values}})
    nested_query = {
        "nested": {
            "path": "workflow_tags",
            "query": {"bool": {"must": must_conditions}},
        }
    }
    if negate:
        return {"bool": {"must_not": [nested_query]}}
    return nested_query


def build_tet_advanced_query(node, wft_mod_abbreviations=None):
    """Recursively compile an advanced TET query tree into an Elasticsearch clause.

    Leaf nodes -- ``{"type": "tet", "match": {short_name: [values], ...},
    "negate": bool}`` -- become nested tag queries; ``{"type": "wft", "match":
    {"workflow_tag_id": [...]}, "negate": bool}`` leaves become nested
    workflow_tags queries so topic and workflow conditions mix in one tree
    (SCRUM-6398). Internal nodes -- ``{"operator": "AND"|"OR", "children":
    [...]}`` -- combine their compiled children with bool.must (AND) or
    bool.should+minimum_should_match:1 (OR). Empty nodes/children collapse away;
    a node with a single effective child returns that child directly. Returns
    ``None`` when nothing to add."""
    if not node:
        return None
    if node.get("type") == "tet":
        match = node.get("match") or {}
        if not match:
            return None
        return _tet_leaf_nested_query(match, node.get("negate", False))
    if node.get("type") == "wft":
        match = node.get("match") or {}
        if not match:
            return None
        return _wft_leaf_nested_query(match, node.get("negate", False), wft_mod_abbreviations)
    children = [build_tet_advanced_query(child, wft_mod_abbreviations) for child in node.get("children", [])]
    children = [child for child in children if child]
    if not children:
        return None
    if len(children) == 1:
        return children[0]
    if str(node.get("operator", "AND")).upper() == "OR":
        return {"bool": {"should": children, "minimum_should_match": 1}}
    return {"bool": {"must": children}}


def add_tet_advanced_query(es_body, tet_advanced_query, wft_mod_abbreviations=None):
    """Attach a compiled advanced TET query tree to ``es_body``'s filter, ANDing
    it with any other filters. Returns True when a clause was added, False when
    the tree was empty (so callers can decide whether to keep the filter block)."""
    compiled = build_tet_advanced_query(tet_advanced_query, wft_mod_abbreviations)
    if compiled is None:
        return False
    if "must" not in es_body["query"]["bool"]["filter"]["bool"]:
        es_body["query"]["bool"]["filter"]["bool"]["must"] = []
    es_body["query"]["bool"]["filter"]["bool"]["must"].append(compiled)
    return True


def tet_mod_scope_filter(path, allowed_mods):
    """The ES filter that keeps the tags owned by one of allowed_mods.

    A tag belongs to the MOD that is its source's secondary_data_provider.
    data_provider is where the data came from and can be a third party (GEO,
    PDB), so filtering on it hid MOD-owned third-party tags (SCRUM-6338).

    Tags indexed before secondary_data_provider existed carry no such field at
    all. An index slot built by an older pipeline (or served as the rollback
    slot after a failed rebuild) would then match nothing and every TET facet
    would come back empty, so those tags fall back to data_provider, which is
    what the facets were scoped by before SCRUM-6338.
    """
    return {
        "bool": {
            "should": [
                {"terms": {f"{path}.secondary_data_provider": allowed_mods}},
                {
                    "bool": {
                        "must_not": {"exists": {"field": f"{path}.secondary_data_provider"}},
                        "filter": {"terms": {f"{path}.data_provider": allowed_mods}}
                    }
                }
            ],
            "minimum_should_match": 1
        }
    }


# SCRUM-6886: the MOD-scoped TET facets share one nested + scope-filter block, so
# Elasticsearch evaluates the scope filter once instead of once per facet. On dev
# (3.58M nested tags, 1 shard) the 9 facets took 24.4s as separate aggregations and
# 12.1s sharing the filter, with identical buckets.
TET_SCOPED_AGGREGATION = "tet_mod_scoped_aggregation"
TET_FACETS_FILTER = "filter_by_other_tet_values"
# The SEA facets count over the other TET filters but not over the SEA value itself,
# so they sit under their own cross-facet filter.
TET_SEA_FACETS_FILTER = "filter_by_other_tet_values_sea"
# (term_key, term_field, facets_limits key) for the facets under TET_FACETS_FILTER
TET_SCOPED_FACETS = [
    ("topics", "topic_entity_tags.topic.keyword", "topics"),
    ("confidence_levels", "topic_entity_tags.confidence_level.keyword", "confidence_levels"),
    ("confidence_scores", "topic_entity_tags.confidence_score", "confidence_scores"),
    ("data_novelty", "topic_entity_tags.data_novelty.keyword", "data_novelty"),
    ("data_context", "topic_entity_tags.data_context.keyword", "data_context"),
    ("source_methods", "topic_entity_tags.source_method.keyword", "source_methods"),
    ("validation_by_professional_biocurator",
     "topic_entity_tags.validation_by_professional_biocurator.keyword",
     "validation_by_professional_biocurator"),
]
# The two SEA facets are merged into one list by process_topic_entity_tags_aggregations;
# they need distinct keys here because they now share a parent aggregation.
TET_SCOPED_SEA_FACETS = [
    ("source_evidence_assertions", "topic_entity_tags.source_evidence_assertion.keyword",
     "source_evidence_assertions"),
    ("source_evidence_assertion_groups", "topic_entity_tags.source_evidence_assertion_group.keyword",
     "source_evidence_assertions"),
]


def tet_facets_filter(tet_facets):
    """The filter that restricts a TET facet to the tags matching the other selected TET values."""
    return {
        "bool": {
            "must": [
                {"range": {f"topic_entity_tags.{filter_field}": {"gte": filter_value[0],
                                                                  "lte": filter_value[1]}}}
                if filter_field == "confidence_score"
                else {"term": {f"topic_entity_tags.{filter_field}.keyword": filter_value}}
                for filter_field, filter_value in tet_facets.items()
            ]
        }
    }


def tet_facet_bucket_aggregation(term_field, size, cross_filtered):
    """The bucketing for one TET facet: a histogram for confidence scores, otherwise terms
    counted per reference (reverse_nested)."""
    if term_field == "topic_entity_tags.confidence_score":
        return {"histogram": {"field": term_field, "interval": 0.05}}
    agg: Dict[str, Any] = {
        "terms": {"field": term_field, "size": size},
        "aggs": {"docs_count": {"reverse_nested": {}}}
    }
    # Keep empty buckets visible for confidence_levels when other TET values are selected
    if cross_filtered and term_field == "topic_entity_tags.confidence_level.keyword":
        agg["terms"]["min_doc_count"] = 0
    return agg


def _tet_facet_group(facets, tet_facets, facets_limits, filter_name):
    """The bucketing aggregations for a group of facets, under one cross-facet filter
    named filter_name when other TET values are selected."""
    cross_filtered = bool(tet_facets)
    buckets = {
        term_key: tet_facet_bucket_aggregation(term_field, facets_limits.get(limit_key, 10), cross_filtered)
        for term_key, term_field, limit_key in facets
    }
    if not cross_filtered:
        return buckets
    return {filter_name: {"filter": tet_facets_filter(tet_facets), "aggs": buckets}}


def create_mod_scoped_tet_aggregation(tet_facets, facets_limits, allowed_mods):
    """One nested aggregation holding every MOD-scoped TET facet under a single scope
    filter (see tet_mod_scope_filter), read back by process_topic_entity_tags_aggregations."""
    sea_tet_facets = {k: v for k, v in tet_facets.items() if k != "source_evidence_assertion"}
    facet_aggs = _tet_facet_group(TET_SCOPED_FACETS, tet_facets, facets_limits, TET_FACETS_FILTER)
    facet_aggs.update(_tet_facet_group(TET_SCOPED_SEA_FACETS, sea_tet_facets, facets_limits,
                                       TET_SEA_FACETS_FILTER))
    return {
        "nested": {"path": "topic_entity_tags"},
        "aggs": {
            "filtered": {
                "filter": tet_mod_scope_filter("topic_entity_tags", allowed_mods),
                "aggs": facet_aggs
            }
        }
    }


def create_filtered_aggregation(path, tet_facets, term_field, term_key, size=10):
    tet_agg: Dict[str, Any] = {"nested": {"path": path}}
    tet_agg["aggs"] = _tet_facet_group([(term_key, term_field, term_key)], tet_facets, {term_key: size},
                                       TET_FACETS_FILTER)
    return tet_agg


def apply_all_tags_tet_aggregations(es_body, tet_facets, facets_limits, tet_data_providers):
    allowed_mods = [dp.upper() for dp in tet_data_providers]

    es_body["aggregations"][TET_SCOPED_AGGREGATION] = create_mod_scoped_tet_aggregation(
        tet_facets, facets_limits, allowed_mods)

    # Genome-scale studies (SCRUM-6614): synthetic summary tags minted by the
    # search indexer for over-cap (reference, entity_type, topic) groups carry
    # large_scale_tag='true'; normal tags omit the field entirely. Unlike the
    # other TET facets this count is deliberately NOT data-provider-scoped:
    # the card badge and the facet filter both treat a reference as
    # large-scale when ANY provider's tag group collapsed, so the count must
    # match them — with dp scoping, a multi-MOD paper whose over-cap group
    # belongs to another MOD was counted 1 but filtered 3 (curator finding).
    es_body["aggregations"]["large_scale_tag_aggregation"] = create_filtered_aggregation(
        path="topic_entity_tags",
        tet_facets=tet_facets,
        term_field="topic_entity_tags.large_scale_tag.keyword",
        term_key="large_scale_tag",
        size=facets_limits.get("large_scale_tag", 10)
    )


# --------------------------- Utility helpers ---------------------------

def ensure_structure(es_body: Dict[str, Any]) -> None:
    if "query" not in es_body:
        es_body["query"] = {}
    if "bool" not in es_body["query"]:
        es_body["query"]["bool"] = {}
    if "filter" not in es_body["query"]["bool"]:
        es_body["query"]["bool"]["filter"] = {"bool": {}}
    if "must" not in es_body["query"]["bool"]["filter"]["bool"]:
        es_body["query"]["bool"]["filter"]["bool"]["must"] = []


def add_resource_titles_to_buckets(aggregation: Dict[str, Any]) -> None:
    """Set name (resource title) and curie on each resource_id facet bucket. A
    failed lookup leaves the buckets keyed by id only, so search still works."""
    buckets = aggregation.get("buckets", [])
    if not buckets:
        return
    try:
        resources = get_resource_titles_by_ids([bucket["key"] for bucket in buckets])
    except Exception as e:
        logger.warning(f"Could not look up resource titles for the resource facet: {e}")
        return
    for bucket in buckets:
        resource = resources.get(str(bucket["key"]))
        if resource:
            bucket["name"] = resource["title"]
            bucket["curie"] = resource["curie"]


def add_resource_titles_to_hits(hits: List[Dict[str, Any]]) -> None:
    """Fill resource_title from the database for hits whose index document has none yet
    (indexed before resource_title was added to the private index). A failed lookup leaves
    the title empty; the UI then falls back to the journal text in the citation."""
    missing = [hit for hit in hits if not hit.get("resource_title") and str(hit.get("resource_id") or "").isdigit()]
    if not missing:
        return
    try:
        resources = get_resource_titles_by_ids([hit["resource_id"] for hit in missing])
    except Exception as e:
        logger.warning(f"Could not look up resource titles for search hits: {e}")
        return
    for hit in missing:
        resource = resources.get(str(hit["resource_id"]))
        if resource:
            hit["resource_title"] = resource["title"]


def add_curie_to_name_values(aggregations: Dict[str, Any]) -> None:
    curie_keys = [bucket["key"] for bucket in aggregations.get("buckets", [])]
    curie_to_name_map = get_map_ateam_curies_to_names(
        category="atpterm",
        curies=[c.upper() for c in curie_keys if c.upper().startswith("ATP:")]
    )
    curie_to_name_map.update(get_map_ateam_curies_to_names(
        category="ecoterm",
        curies=[c.upper() for c in curie_keys if c.upper().startswith("ECO:")]
    ))

    for bucket in aggregations.get("buckets", []):
        key_u = bucket["key"].upper()
        curie_name = curie_to_name_map.get(key_u, "Unknown")
        if key_u == "ECO:0006155":
            curie_name = "manual"
        elif key_u == "ECO:0007669":
            curie_name = "automated"
        elif key_u == "ECO:0008004":
            curie_name = "machine learning"
        elif key_u == "ECO:0008021":
            curie_name = "string matching"
        elif key_u == "ATP:0000035":
            curie_name = "author"
        elif key_u == "ATP:0000036":
            curie_name = "professional biocurator"
        elif key_u == "ATP:0000335":
            curie_name= "unspecified"
        bucket["name"] = curie_name


def get_atp_ids(root_atp_ids: List[str]) -> List[str]:
    # When include_names=False (default), atp_get_all_descendants returns List[str]
    return [child for root in root_atp_ids for child in cast(List[str], atp_get_all_descendants(root))]


# --------------------------- ORCID helpers (kept local) ---------------------------

def normalize_orcid(raw: str) -> str:
    """
    Strip optional 'ORCID:' prefix (any case), trim, lowercase.
    If the input doesn't match, returns trimmed lowercase original.
    """
    m = _ORCID_INPUT.match(raw or "")
    if not m:
        return (raw or "").strip().lower()
    return m.group(1).lower()


def orcid_variants(raw: str) -> List[str]:
    s = (raw or "").strip()
    m = _ORCID_INPUT.match(s)
    hyph = m.group(1) if m else s
    hyph_l = hyph.lower()
    hyph_u = hyph.upper()

    return [
        hyph_l, hyph_u,
        f"orcid:{hyph_l}", f"ORCID:{hyph_u}",
        f"https://orcid.org/{hyph_l}", f"http://orcid.org/{hyph_l}",
        f"https://orcid.org/{hyph_u}", f"http://orcid.org/{hyph_u}",
        hyph_l.replace("-", ""), hyph_u.replace("-", "")
    ]


def orcid_prefix(hyph_lower: str) -> str:
    """First 3 blocks for prefix searches, e.g. '0000-0001-1111'."""
    if "-" in hyph_lower:
        parts = hyph_lower.split("-")
        if len(parts) >= 3:
            return "-".join(parts[:3])
    return hyph_lower[:13]


def extract_orcid_core(raw: str) -> Optional[str]:
    """
    Return the hyphenated ORCID core (lowercased), e.g., '0000-0001-1111-1111',
    or None if it doesn't look like an ORCID.
    """
    if not raw:
        return None
    s = raw.strip()
    m = _ORCID_INPUT.match(s)
    if m:
        return m.group(1).lower()
    if s.upper().startswith("ORCID:"):
        tail = s.split(":", 1)[1].strip()
        m2 = _ORCID_INPUT.match(tail)
        if m2:
            return m2.group(1).lower()
    return None


def nested_orcid_exact(core_lower: str) -> dict:
    """
    - Accepts bare, ORCID:-prefixed, URL, and no-hyphen forms.
    - Queries authors.orcid.keyword (exact string match via normalizer).
    """
    variants = orcid_variants(core_lower)  # uses your existing helper
    return {
        "nested": {
            "path": "authors",
            "query": {"terms": {"authors.orcid.keyword": variants}},
            "score_mode": "max",
        }
    }


# example input: "  Yeast：   cell   cycle　"
# example output: "Yeast: cell cycle"
# Changes made:
# Full-width colon (：) → standard ASCII colon (:)
# Full-width space (　) → normal space
# Multiple spaces collapsed into one
# Leading/trailing spaces trimmed
def normalize_user_query(s: str) -> str:
    if not s:
        return s
    s = unicodedata.normalize("NFKC", s)   # fixes full-width punctuation like '：'
    s = re.sub(r'\s+', ' ', s).strip()
    return s


def looks_like_xref_id_without_prefix(s: str) -> bool:
    s = (s or "").strip()
    if ":" in s:
        return False
    return any(pat.match(s) for pat in _XREF_BARE_PATTERNS)
