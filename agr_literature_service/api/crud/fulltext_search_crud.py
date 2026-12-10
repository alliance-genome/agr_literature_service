"""
Full-text search (SCRUM-7110): the "fulltext" and "sentence" scopes on the
separate full-text index (see fulltext_index_utils), combined with the main
reference search by curie.

Full text      the typed text is also searched in the papers' full text; papers
               matching only there are added to the main text match with a lower
               boost. Facets work on the reference index exactly as before.
Sentence       keywords and selected entities must occur together in one
               sentence (main text or supplements):
                 * keywords: the typed text (quoted phrases allowed);
                 * a specific entity (advanced search entity picker): expanded at
                   query time into its names and synonyms from the A-team data;
                 * an entity type without a specific entity ("any gene"): any
                   entity of that type tagged on that paper, checked per paper
                   against its current topic entity tags.
               At least one keyword or specific entity is required, because it
               is what Elasticsearch searches for; entity types are then checked
               in the sentences it returns. No entity markup is stored in the
               index, so tag changes never require re-indexing.
"""
import html
import logging
import re
import time
import unicodedata
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple

from elasticsearch import helpers
from fastapi import HTTPException, status
from sqlalchemy import bindparam, text

from agr_literature_service.api.config import config
from agr_literature_service.api.crud.fulltext_index_utils import (
    MAIN_MD_CLASS, SENTENCE_POSITION_GAP, SUPPLEMENT_MD_CLASS, fulltext_enabled, get_fulltext_es,
)

logger = logging.getLogger(__name__)

SCOPE_METADATA = "metadata"
SCOPE_FULLTEXT = "fulltext"
SCOPE_SENTENCE = "sentence"
SCOPES = {SCOPE_METADATA, SCOPE_FULLTEXT, SCOPE_SENTENCE}
# The search box's "Full text only" field: the text is looked for in the full
# text (whole paper, or sentences) and never in the metadata.
FULLTEXT_FIELD = "Fulltext"

SENTENCE_SCOPE_REQUIREMENT = ("Sentence search needs at least one keyword in the search box "
                              "or one specific entity selected in the advanced search.")

# Full text scope: how many full-text matches (by score) are added to the main query.
PAPER_SCOPE_MAX_CURIES = 10000
# A full-text-only match counts for less than a title/abstract match.
PAPER_SCOPE_BOOST = 0.3
# Sentence scope: most papers in one curie filter. Curie filters must stay under
# index.max_terms_count (65,536).
SENTENCE_SCOPE_MAX_PAPERS = 60000
# Sentence scope with entity types: most candidate papers read from the full-text
# index when the paper filters do not narrow the search; the per-paper check
# drops untagged papers cheaply, from the tags, before reading sentences.
SENTENCE_SCOPE_MAX_CANDIDATES = 300000
# Sentence queries never allow more gaps than this, which is below the position
# gap between two sentences, so all their terms are in one sentence.
SENTENCE_MAX_GAPS = min(500, SENTENCE_POSITION_GAP - 1)
# Papers per highlight request when checking entity types per paper.
VERIFY_BATCH = 100
VERIFY_WORKERS = 6
PASSAGES_PER_HIT = 5
# Passages longer than this are cut around their first match.
PASSAGE_MAX_CHARS = 400
# Names shorter than this (after folding to letters and digits) match too much text.
MIN_NAME_CHARS = 3
MAX_NAMES_PER_ENTITY = 50

SENTENCE_FIELDS = ("sentences", "supplement_sentences")
# The parts of a paper a full-text or sentence search may look in (the
# fulltext_sources request parameter); at least one, both by default.
SOURCE_FIELDS = {"main": "sentences", "supplement": "supplement_sentences"}


def fields_for_sources(sources: Optional[List[str]]) -> Tuple[str, ...]:
    if sources is None:
        return SENTENCE_FIELDS
    unknown = [s for s in sources if s not in SOURCE_FIELDS]
    if unknown or not sources:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST,
                            detail="fulltext_sources must name at least one of: " + ", ".join(SOURCE_FIELDS))
    return tuple(f for f in SENTENCE_FIELDS if f in {SOURCE_FIELDS[s] for s in sources})


# ATP entity type -> (A-team slot annotation column, slot annotation type prefix)
ENTITY_TYPE_SLOTS = {
    "ATP:0000005": ("singlegene_id", "Gene"),
    "ATP:0000006": ("singleallele_id", "Allele"),
    "ATP:0000110": ("singleallele_id", "Allele"),
    "ATP:0000285": ("singleallele_id", "Allele"),
    "ATP:0000027": ("singleagm_id", "Agm"),
    "ATP:0000025": ("singleagm_id", "Agm"),
    "ATP:0000026": ("singleagm_id", "Agm"),
    "ATP:0000013": ("singleconstruct_id", "Construct"),
}
# entity types whose entities are ontology terms (name + exact synonyms)
ONTOLOGY_ENTITY_TYPES = {"ATP:0000123"}


# ------------------------------- text matching -------------------------------

_TOKEN_RE = re.compile(r"[^\W_]+")


def _fold(value: str) -> str:
    """Lowercase and strip accents, like the index's lowercase + asciifolding."""
    value = unicodedata.normalize("NFKD", value)
    return "".join(c for c in value if not unicodedata.combining(c)).lower()


def tokenize(value: str) -> List[str]:
    return _TOKEN_RE.findall(_fold(value))


def _token_spans(value: str) -> List[Tuple[str, int, int]]:
    # folding never changes how many characters precede a letter or digit in the
    # texts we index, closely enough for highlighting; spans come from the original
    folded = _fold(value)
    if len(folded) != len(value):
        return [(m.group(0).lower(), m.start(), m.end()) for m in _TOKEN_RE.finditer(value)]
    return [(m.group(0), m.start(), m.end()) for m in _TOKEN_RE.finditer(folded)]


def parse_keywords(query: Optional[str]) -> List[str]:
    """Keywords and "quoted phrases" of the search box text, each required."""
    if not query:
        return []
    keywords = [phrase.strip() for phrase in re.findall(r'"([^"]+)"', query)]
    rest = re.sub(r'"[^"]*"', " ", query)
    keywords.extend(word for word in rest.split() if word.upper() not in ("AND", "+"))
    return [k for k in keywords if tokenize(k)]


# ----------------------------- entity selections ------------------------------

@dataclass
class EntityCondition:
    """One sentence condition from the advanced search: specific entities (any of
    their names), or a category checked against each paper's own tags: an entity
    type, a topic (any entity tagged under it), or both."""
    entity_type: Optional[str]
    entities: List[str] = field(default_factory=list)
    names: List[str] = field(default_factory=list)  # filled for specific entities
    topics: List[str] = field(default_factory=list)  # category: entities tagged under these topics

    @property
    def is_category(self) -> bool:
        return not self.entities


def entity_conditions_from_advanced_query(node: Optional[Dict[str, Any]]) -> List[EntityCondition]:
    """Positive topic-entity-tag leaves of the advanced query tree that name an
    entity or an entity type. Each leaf is one condition; the leaves are ANDed
    (same sentence)."""
    conditions: List[EntityCondition] = []

    def walk(n: Optional[Dict[str, Any]]) -> None:
        if not n:
            return
        if n.get("type") == "tet":
            if n.get("negate"):
                return
            match = n.get("match") or {}
            conditions.extend(_leaf_conditions([e for e in match.get("entity", []) if e],
                                               [t for t in match.get("entity_type", []) if t],
                                               [t for t in match.get("topic", []) if t]))
            return
        for child in n.get("children", []) or []:
            walk(child)

    walk(node)
    return conditions


def _atp_curie(value: str) -> str:
    """An ATP curie as the database has it. Facet values come from the reference
    index, whose keyword fields are lowercased ("atp:0000005"), while the tags in
    the database hold "ATP:0000005"; ATP curies are always uppercase."""
    return value.upper() if value.lower().startswith("atp:") else value


def _leaf_conditions(entities: List[str], entity_types: List[str], topics: List[str]) -> List[EntityCondition]:
    """The sentence conditions of one tag selection. Specific entities are looked
    for by name. Without one, an entity type and/or a topic is a category: any
    entity of that type, tagged under that topic, on the paper itself."""
    entity_types = [_atp_curie(t) for t in entity_types]
    topics = [_atp_curie(t) for t in topics]
    if entities:
        return [EntityCondition(entity_types[0] if entity_types else None, list(entities))]
    if entity_types:
        return [EntityCondition(t, topics=list(topics)) for t in entity_types]
    if topics:
        return [EntityCondition(None, topics=list(topics))]
    return []


def entity_conditions_from_flat_facets(tet_nested_facets_values: Optional[Dict[str, Any]]) -> List[EntityCondition]:
    conditions: List[EntityCondition] = []

    def values(facet: Dict[str, Any], *keys: str) -> List[str]:
        for key in keys:
            value = facet.get(key)
            if value:
                return [value] if isinstance(value, str) else [v for v in value if v]
        return []

    for facet in (tet_nested_facets_values or {}).get("tet_facets_values", []) or []:
        conditions.extend(_leaf_conditions(
            values(facet, "topic_entity_tags.entity.keyword", "topic_entity_tags.entity"),
            values(facet, "topic_entity_tags.entity_type.keyword"),
            values(facet, "topic_entity_tags.topic.keyword", "topic_entity_tags.topic")))
    return conditions


# Single-word names that are also ordinary English words match far more text
# than the entity (FlyBase has genes named "not", "white", "hairy", ...), so they
# are not used as names. Multi-word names and symbols with digits are kept.
COMMON_WORD_NAMES = frozenset("""
a about above across after again against all almost alone along also always am among an and another any are
around as at away back bad be became because become been before being below best better between big black
blue both brown but by call came can cannot case cell cells change could cut day did do does done down dumpy
during each early end even ever every eye eyes face fat few find first for found four free from front full gene
genes get give go going gone good got great green grey had half hairy hand has have he head heart her here
high him his how if ii iii in into is it its just keep kind king large last late left less let like line little
long low made main major make man many may me might more most much must my near need never new next nine no
none nor not now null of off old on once one only open or other our out over own part per plus point put rather
red rest right round run same see seen set seven several she short should show shown side since single six
small so some soon still such sun take ten than that the their them then there these they thin this those three
through time to too top total tour two under up upon us use used very was water way we well went were what when
where which while white who whole why will wing wings with within without would yellow yes yet you your
""".split())


def _clean_names(names: Iterable[str]) -> List[str]:
    seen: Set[Tuple[str, ...]] = set()
    cleaned = []
    for name in names:
        tokens = tuple(tokenize(name or ""))
        if not tokens or sum(len(t) for t in tokens) < MIN_NAME_CHARS or tokens in seen:
            continue
        if len(tokens) == 1 and (tokens[0].isdigit() or tokens[0] in COMMON_WORD_NAMES):
            continue
        seen.add(tokens)
        cleaned.append(name.strip())
    return cleaned[:MAX_NAMES_PER_ENTITY]


_names_cache: Dict[str, List[str]] = {}


def get_entity_names(entity_type: Optional[str], curies: Iterable[str]) -> Dict[str, List[str]]:
    """Names and synonyms of entities from the A-team database, cached per process."""
    curies = [c for c in curies if c]
    result: Dict[str, List[str]] = {c: _names_cache[c] for c in curies if c in _names_cache}
    missing = [c for c in curies if c not in result]
    if not missing:
        return result
    from agr_literature_service.api.crud.ateam_db_helpers import create_ateam_db_session
    found: Dict[str, Set[str]] = {c: set() for c in missing}
    session = create_ateam_db_session()
    try:
        is_ontology = entity_type in ONTOLOGY_ENTITY_TYPES or (
            entity_type is None and all(":" in c and not c.split(":")[0].isupper() for c in missing))
        if entity_type in ENTITY_TYPE_SLOTS:
            column, prefix = ENTITY_TYPE_SLOTS[entity_type]
            entity_table = "reagent" if prefix == "Construct" else "biologicalentity"
            sql = text(f"""
                SELECT e.primaryexternalid, sa.displaytext
                  FROM {entity_table} e
                  JOIN slotannotation sa ON sa.{column} = e.id
                 WHERE e.primaryexternalid IN :curies
                   AND sa.slotannotationtype IN :types
                   AND coalesce(sa.obsolete, false) = false
            """).bindparams(bindparam("curies", expanding=True), bindparam("types", expanding=True))
            types = [f"{prefix}{kind}SlotAnnotation" for kind in ("Symbol", "FullName", "SystematicName", "Synonym")]
            rows = session.execute(sql, {"curies": missing, "types": types}).fetchall()
        elif is_ontology or entity_type is None:
            sql = text("""
                SELECT o.curie, o.name FROM ontologyterm o WHERE o.curie IN :curies
                UNION
                SELECT o.curie, s.name
                  FROM ontologyterm o
                  JOIN ontologyterm_synonym os ON os.ontologyterm_id = o.id
                  JOIN synonym s ON s.id = os.synonyms_id
                 WHERE o.curie IN :curies AND coalesce(s.hasexactsynonym, false)
            """).bindparams(bindparam("curies", expanding=True))
            rows = session.execute(sql, {"curies": missing}).fetchall()
        else:
            rows = []
        for curie, name in rows:
            if curie in found and name:
                found[curie].add(name)
    finally:
        session.close()
    for curie, names in found.items():
        # sort longest first so the longest name is highlighted when names overlap
        _names_cache[curie] = _clean_names(sorted(names, key=lambda n: (-len(n), n)))
        result[curie] = _names_cache[curie]
    return result


def tagged_entities_by_reference(db, reference_ids: List[int], entity_type: Optional[str],
                                 topics: List[str]) -> Dict[int, Dict[str, Set[str]]]:
    """{reference_id: {entity_type: {entity curie}}} of the papers' positive tags
    that have an entity, of entity_type and/or under one of topics."""
    if not reference_ids or not (entity_type or topics):
        return {}
    where = ["reference_id IN :refs", "entity IS NOT NULL", "coalesce(negated, false) = false"]
    params: Dict[str, Any] = {"refs": reference_ids}
    binds = [bindparam("refs", expanding=True)]
    if entity_type:
        where.append("entity_type = :entity_type")
        params["entity_type"] = entity_type
    if topics:
        where.append("topic IN :topics")
        params["topics"] = topics
        binds.append(bindparam("topics", expanding=True))
    # one row per (paper, entity): several sources often tag the same entity
    sql = text("SELECT DISTINCT reference_id, entity_type, entity FROM topic_entity_tag WHERE "
               + " AND ".join(where)).bindparams(*binds)
    out: Dict[int, Dict[str, Set[str]]] = {}
    for ref_id, tag_entity_type, entity in db.execute(sql, params):
        out.setdefault(ref_id, {}).setdefault(tag_entity_type, set()).add(entity)
    return out


def category_has_tagged_entities(db, condition: EntityCondition) -> bool:
    """Whether any tag anywhere has an entity for this category; a topic whose tags
    never name an entity cannot be looked for in the text."""
    where = ["entity IS NOT NULL", "coalesce(negated, false) = false"]
    params: Dict[str, Any] = {}
    binds = []
    if condition.entity_type:
        where.append("entity_type = :entity_type")
        params["entity_type"] = condition.entity_type
    if condition.topics:
        where.append("topic IN :topics")
        params["topics"] = condition.topics
        binds.append(bindparam("topics", expanding=True))
    sql = text("SELECT 1 FROM topic_entity_tag WHERE " + " AND ".join(where) + " LIMIT 1").bindparams(*binds)
    return db.execute(sql, params).first() is not None


# ------------------------------ query building --------------------------------

def _interval_rule(value: str) -> Dict[str, Any]:
    return {"match": {"query": value, "max_gaps": 0, "ordered": True}}


def _sentence_rule(keywords: List[str], specific: List[EntityCondition]) -> Dict[str, Any]:
    rules = [_interval_rule(k) for k in keywords]
    for condition in specific:
        names = condition.names or condition.entities
        any_of = [_interval_rule(n) for n in names]
        rules.append(any_of[0] if len(any_of) == 1 else {"any_of": {"intervals": any_of}})
    if len(rules) == 1:
        return rules[0]
    return {"all_of": {"intervals": rules, "ordered": False, "max_gaps": SENTENCE_MAX_GAPS}}


def _sentence_query(rule: Dict[str, Any], fields: Tuple[str, ...]) -> Dict[str, Any]:
    return {"bool": {"should": [{"intervals": {f: rule}} for f in fields], "minimum_should_match": 1}}


def _anchor_highlight_query(keywords: List[str], specific: List[EntityCondition],
                            fields: Tuple[str, ...]) -> Dict[str, Any]:
    """Selects the sentences worth checking: any keyword or specific-entity name."""
    values = list(keywords)
    for condition in specific:
        values.extend(condition.names or condition.entities)
    return {"bool": {"should": [{"match_phrase": {f: v}} for v in values for f in fields],
                     "minimum_should_match": 1}}


# --------------------------- per-sentence checking ----------------------------

# A highlight: character start, end, and the CSS class of the <em> (None for a
# keyword or a specific entity; category_class(i) for the i-th category condition,
# so that each set-of-terms condition can be shown in its own colour).
Mark = Tuple[int, int, Optional[str]]


def category_class(index: int) -> str:
    return f"ft-cat-{index}"


# first token of a name -> the token tuples of the names starting with it
NameIndex = Dict[str, List[Tuple[str, ...]]]


def name_index(phrases: Iterable[List[str]]) -> NameIndex:
    """Index names (token lists) by their first token, so that a sentence is
    scanned once whatever the number of names (a paper can have hundreds)."""
    index: NameIndex = {}
    for phrase in phrases:
        if phrase:
            index.setdefault(phrase[0], []).append(tuple(phrase))
    return index


def _matches_at(tokens: List[str], index: NameIndex) -> List[Tuple[int, int]]:
    """(start, end) token positions of every indexed name in tokens."""
    found = []
    n = len(tokens)
    for i, token in enumerate(tokens):
        for phrase in index.get(token, ()):
            end = i + len(phrase)
            if end <= n and (len(phrase) == 1 or tuple(tokens[i:end]) == phrase):
                found.append((i, end))
    return found


def _fast_tokens(value: str) -> List[str]:
    return _TOKEN_RE.findall(value.lower() if value.isascii() else _fold(value))


@dataclass
class SentenceCheck:
    keywords: List[NameIndex]  # one per keyword
    specific: List[NameIndex]  # one per specific-entity condition: any of its names

    @classmethod
    def build(cls, keywords: List[str], specific: List[EntityCondition]) -> "SentenceCheck":
        return cls([name_index([tokenize(k)]) for k in keywords],
                   [name_index(tokenize(n) for n in (c.names or c.entities)) for c in specific])

    def match(self, sentence: str, category_names: List[NameIndex],
              want_marks: bool = True) -> Optional[List[Mark]]:
        """None unless the sentence meets every condition; else the marks to
        highlight (empty when want_marks is False, which skips the offsets).
        category_names: per entity type / topic condition, the paper's own
        tagged entities' names; their marks carry the condition's class."""
        if want_marks:
            spans = _token_spans(sentence)
            tokens = [span[0] for span in spans]
        else:
            tokens = _fast_tokens(sentence)
        marks: List[Tuple[int, int, Optional[str]]] = []
        indexes: List[Tuple[NameIndex, Optional[str]]] = [(index, None) for index in self.keywords + self.specific]
        indexes.extend((index, category_class(i)) for i, index in enumerate(category_names))
        for index, css_class in indexes:
            found = _matches_at(tokens, index)
            if not found:
                return None
            if want_marks:
                marks.extend((a, b, css_class) for a, b in found)
        return [(spans[a][1], spans[b - 1][2], c) for a, b, c in marks] if want_marks else []


def _mark(sentence: str, marks: List[Mark]) -> str:
    """The sentence as HTML-escaped text, with the matches in <em>; a category
    match carries its condition's class. Where matches overlap the first (then
    the longest) wins."""
    out, last = [], 0
    for start, end, css_class in sorted(set(marks), key=lambda m: (m[0], -m[1], m[2] or "")):
        if start < last:
            continue
        open_tag = f'<em class="{css_class}">' if css_class else "<em>"
        out.append(html.escape(sentence[last:start]) + open_tag + html.escape(sentence[start:end]) + "</em>")
        last = end
    out.append(html.escape(sentence[last:]))
    return "".join(out)


# ------------------------------- the searches ---------------------------------

@dataclass
class FulltextPlan:
    scope: str
    keywords: List[str] = field(default_factory=list)
    specific: List[EntityCondition] = field(default_factory=list)
    categories: List[EntityCondition] = field(default_factory=list)
    info: Dict[str, Any] = field(default_factory=dict)
    fields: Tuple[str, ...] = SENTENCE_FIELDS  # the parts of the papers searched


def plan_fulltext_search(scope: Optional[str], query: Optional[str], query_fields: Optional[str],
                         tet_advanced_query: Optional[Dict[str, Any]],
                         tet_nested_facets_values: Optional[Dict[str, Any]],
                         sources: Optional[List[str]] = None) -> Optional[FulltextPlan]:
    """None when the search does not use the full-text index."""
    scope = (scope or SCOPE_METADATA).lower()
    if scope not in SCOPES:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=f"unknown fulltext_scope {scope!r}")
    if query_fields == FULLTEXT_FIELD and scope == SCOPE_METADATA:
        scope = SCOPE_FULLTEXT  # a full-text-only search cannot be a metadata search
    if scope == SCOPE_METADATA:
        return None
    if not fulltext_enabled():
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Full-text search is not available here")
    text_query = query if query_fields in (None, "All", FULLTEXT_FIELD) else None
    if scope == SCOPE_FULLTEXT and not text_query:
        return None
    conditions = entity_conditions_from_advanced_query(tet_advanced_query) \
        + entity_conditions_from_flat_facets(tet_nested_facets_values)
    plan = FulltextPlan(scope, keywords=parse_keywords(text_query),
                        specific=[c for c in conditions if not c.is_category],
                        categories=[c for c in conditions if c.is_category],
                        fields=fields_for_sources(sources))
    if scope == SCOPE_FULLTEXT:
        # Papers match on the keywords only (the tag selections filter them in the
        # reference search, as in the metadata search); the selected entities and
        # the papers' entities under the selected types/topics are only highlighted
        # in the shown sentences.
        _resolve_conditions(plan)
        return plan
    _resolve_conditions(plan)
    if not plan.keywords and not plan.specific and not plan.categories:
        return None  # nothing to look for in the text: the metadata search
    if not plan.keywords and not plan.specific:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=SENTENCE_SCOPE_REQUIREMENT)
    if len(plan.keywords) == 1 and not plan.specific and not plan.categories:
        # One keyword is alone in any sentence it is in, so "same sentence" adds
        # nothing: search the whole paper instead, which also finds the word in
        # the title, abstract and other metadata. The client tells the user.
        plan.scope = SCOPE_FULLTEXT
        plan.info["switched_from_scope"] = SCOPE_SENTENCE
        plan.info["switch_reason"] = "single_condition"
    return plan


def _resolve_conditions(plan: FulltextPlan) -> None:
    """Drop topics whose tags never name an entity (they stay filters on the
    papers) and look up the names of the specific entities."""
    if plan.categories:
        # A topic counts only if some tag under it has an entity; otherwise it
        # stays what it is in the metadata search, a filter on the papers.
        from agr_literature_service.api.database.main import SessionLocal
        with SessionLocal() as db:
            usable = [c for c in plan.categories if c.entity_type or category_has_tagged_entities(db, c)]
        dropped = [t for c in plan.categories if c not in usable for t in c.topics]
        if dropped:
            plan.info["topics_without_entity_tags"] = dropped
        plan.categories = usable
    for condition in plan.specific:
        names_by_curie = get_entity_names(condition.entity_type, condition.entities)
        names = [n for c in condition.entities for n in names_by_curie.get(c, [])]
        condition.names = _clean_names(names) or list(condition.entities)


def paper_scope_curies(plan: FulltextPlan) -> List[str]:
    """Curies of the papers whose full text has all the keywords, best first."""
    started = time.time()
    es = get_fulltext_es()
    body = {
        "query": {"simple_query_string": {"query": " ".join(f'"{k}"' if " " in k else k for k in plan.keywords),
                                          "fields": list(plan.fields), "default_operator": "and"}},
        # doc values, not _source: _source is every sentence of the paper
        "_source": False, "docvalue_fields": ["curie"], "size": PAPER_SCOPE_MAX_CURIES, "track_total_hits": True,
    }
    res = es.search(index=config.FULLTEXT_ELASTICSEARCH_INDEX, body=body)
    curies = [hit["fields"]["curie"][0] for hit in res["hits"]["hits"]]
    plan.info.update({"fulltext_matches": res["hits"]["total"]["value"], "fulltext_used": len(curies),
                      "fulltext_ms": int((time.time() - started) * 1000)})
    return curies


def sentence_scope_candidates(plan: FulltextPlan, restrict_curies: Optional[List[str]] = None,
                              max_papers: int = SENTENCE_SCOPE_MAX_PAPERS,
                              with_scores: bool = True) -> Dict[str, Tuple[int, float]]:
    """{curie: (reference_id, score)} of the papers with a sentence meeting the
    keyword and specific-entity conditions (entity types are checked later, per
    paper), among restrict_curies when given. The score of an intervals query
    grows with the number of matching sentences, so it ranks papers by how
    often the conditions are met."""
    started = time.time()
    es = get_fulltext_es(timeout=300)
    query: Dict[str, Any] = _sentence_query(_sentence_rule(plan.keywords, plan.specific), plan.fields)
    if restrict_curies is not None:
        query = {"bool": {"must": [query], "filter": [{"terms": {"curie": restrict_curies}}]}}
    candidates: Dict[str, Tuple[int, float]] = {}
    for hit in helpers.scan(es, index=config.FULLTEXT_ELASTICSEARCH_INDEX, size=5000,
                            # doc values, not _source: _source is every sentence of the paper
                            # scores are skipped when the per-paper check counts sentences anyway
                            query={"query": query, "_source": False, "docvalue_fields": ["curie"],
                                   "track_scores": with_scores}):
        candidates[hit["fields"]["curie"][0]] = (int(hit["_id"]), hit.get("_score") or 0.0)
        if len(candidates) >= max_papers:
            plan.info["truncated"] = True
            break
    plan.info.update({"candidate_papers": len(candidates), "candidates_ms": int((time.time() - started) * 1000)})
    return candidates


RANK_BANDS = 20


def rank_boost_clauses(values: Dict[str, float]) -> List[Dict[str, Any]]:
    """Ranks papers in the reference search by a per-paper value (number of
    matching sentences, or the full-text score). Each paper gets a band from 1 to
    RANK_BANDS -- one band per distinct value when there are few, else bands of
    about equal size -- and the band is added as a constant score, so ordering by
    _score puts the most matches first. Equal values always share a band."""
    if not values:
        return []
    distinct = sorted(set(values.values()))
    if len(distinct) <= RANK_BANDS:
        band_of = {v: i + 1 for i, v in enumerate(distinct)}
    else:
        ordered = sorted(values.values())
        band_size = -(-len(ordered) // RANK_BANDS)
        first_index: Dict[float, int] = {}
        for i, v in enumerate(ordered):
            first_index.setdefault(v, i)
        band_of = {v: first_index[v] // band_size + 1 for v in distinct}
    by_band: Dict[int, List[str]] = {}
    for curie, value in values.items():
        by_band.setdefault(band_of[value], []).append(curie)
    return [{"constant_score": {"filter": {"terms": {"curie.keyword": sorted(curies)}}, "boost": float(band)}}
            for band, curies in sorted(by_band.items())]


def _fetch_matching_sentences(es, reference_ids: List[int], highlight_query: Dict[str, Any],
                              fields: Tuple[str, ...] = SENTENCE_FIELDS) -> Dict[int, List[Tuple[str, str]]]:
    """{reference_id: [(field, sentence)]} for the sentences that contain an anchor."""
    body = {
        "query": {"ids": {"values": [str(r) for r in reference_ids]}},
        "_source": False, "size": len(reference_ids),
        "highlight": {
            "type": "unified", "highlight_query": highlight_query, "require_field_match": True,
            "pre_tags": [""], "post_tags": [""],
            "fields": {f: {"number_of_fragments": 0} for f in fields},
        },
    }
    res = es.search(index=config.FULLTEXT_ELASTICSEARCH_INDEX, body=body)
    out: Dict[int, List[Tuple[str, str]]] = {}
    for hit in res["hits"]["hits"]:
        out[int(hit["_id"])] = [(f, s) for f in fields for s in hit.get("highlight", {}).get(f, [])]
    return out


def _chunks(items: List[Any], size: int) -> Iterable[List[Any]]:
    for i in range(0, len(items), size):
        yield items[i:i + size]


def _category_names(db, plan: FulltextPlan, reference_ids: List[int],
                    timings: Dict[str, float]) -> Dict[int, List[List[str]]]:
    """Per paper that has a tagged entity for every category condition (entity
    type and/or topic): per condition, the names of those entities.
    Papers missing one are left out, so their sentences are never fetched."""
    started = time.time()
    chunks = list(_chunks(reference_ids, 5000))
    # per condition: {reference_id: {entity_type: {entity}}}
    per_condition: List[Dict[int, Dict[str, Set[str]]]] = []
    for condition in plan.categories:
        tagged: Dict[int, Dict[str, Set[str]]] = {}
        if len(chunks) <= 1:
            for chunk in chunks:
                tagged.update(tagged_entities_by_reference(db, chunk, condition.entity_type, condition.topics))
        else:
            # one session per thread: a session must not be shared between threads
            from agr_literature_service.api.database.main import SessionLocal

            def read_tags(chunk: List[int], cond: EntityCondition = condition) -> Dict[int, Dict[str, Set[str]]]:
                with SessionLocal() as session:
                    return tagged_entities_by_reference(session, chunk, cond.entity_type, cond.topics)

            with ThreadPoolExecutor(max_workers=VERIFY_WORKERS) as pool:
                for part in pool.map(read_tags, chunks):
                    tagged.update(part)
        per_condition.append(tagged)
    keep = [r for r in reference_ids if all(tagged.get(r) for tagged in per_condition)]
    timings["tags_ms"] = (time.time() - started) * 1000
    started = time.time()
    curies_by_type: Dict[str, Set[str]] = {}
    for tagged in per_condition:
        for r in keep:
            for entity_type, curies in tagged[r].items():
                curies_by_type.setdefault(entity_type, set()).update(curies)
    names: Dict[str, List[str]] = {}
    for entity_type, curies in curies_by_type.items():
        for chunk in _chunks(sorted(curies), 5000):
            names.update(get_entity_names(entity_type, chunk))
    timings["names_ms"] = (time.time() - started) * 1000
    return {r: [sorted({n for curies in tagged[r].values() for c in curies for n in names.get(c, [])})
                for tagged in per_condition]
            for r in keep}


def matching_passages(db, plan: FulltextPlan, reference_ids: List[int],
                      limit: Optional[int] = PASSAGES_PER_HIT,
                      prefetch_sentences: bool = False) -> Dict[int, Dict[str, Any]]:
    """{reference_id: {"count": n, "passages": [...]}} for papers with at least one
    sentence meeting every condition (entity types included). With entity types,
    the papers' tags and their names are read first, in a few large queries, and
    sentences are fetched only for papers tagged with every selected type. With
    limit 0 only the counts are wanted (the per-paper check of a whole search);
    otherwise each passage also names the file it comes from."""
    phase = "check" if limit == 0 else "page"
    timings: Dict[str, float] = {}
    category_names: Dict[int, List[List[str]]] = {}
    es = get_fulltext_es(timeout=120)
    check = SentenceCheck.build(plan.keywords, plan.specific)
    highlight_query = _anchor_highlight_query(plan.keywords, plan.specific, plan.fields)
    results: Dict[int, Dict[str, Any]] = {}
    started = time.time()
    if plan.categories and prefetch_sentences:
        # The papers already passed the tag filters, so nearly all have tags:
        # fetch their sentences while the tags and names are read.
        with ThreadPoolExecutor(max_workers=VERIFY_WORKERS) as pool:
            fetched = [(batch, pool.submit(_fetch_matching_sentences, es, batch, highlight_query))
                       for batch in _chunks(reference_ids, VERIFY_BATCH)]
            category_names = _category_names(db, plan, reference_ids, timings)
            for batch, future in fetched:
                results.update(_check_batch(plan, check, batch, future.result(), category_names, limit))
        timings["sentences_ms"] = (time.time() - started) * 1000
    else:
        if plan.categories:
            category_names = _category_names(db, plan, reference_ids, timings)
            reference_ids = [r for r in reference_ids if r in category_names]
            started = time.time()

        def run_batch(batch: List[int]) -> Dict[int, Dict[str, Any]]:
            sentences = _fetch_matching_sentences(es, batch, highlight_query, plan.fields)
            return _check_batch(plan, check, batch, sentences, category_names, limit)

        batches = list(_chunks(reference_ids, VERIFY_BATCH))
        if len(batches) <= 1:
            for batch in batches:
                results.update(run_batch(batch))
        else:
            with ThreadPoolExecutor(max_workers=VERIFY_WORKERS) as pool:
                for part in pool.map(run_batch, batches):
                    results.update(part)
        timings["sentences_ms"] = (time.time() - started) * 1000
    if limit != 0 and results:
        started = time.time()
        attach_passage_files(es, results)
        timings["files_ms"] = (time.time() - started) * 1000
    plan.info.setdefault("timings_ms", {}).update({f"{phase}_{k}": int(v) for k, v in timings.items()})
    if phase == "check":
        plan.info["papers_checked_for_sentences"] = len(reference_ids)
    return results


def attach_passage_files(es, results: Dict[int, Dict[str, Any]]) -> None:
    """Give each passage the Markdown file its sentence comes from (display name,
    file class, referencefile_id) and the file that Markdown was converted from
    (PDF, nXML, docx, xlsx, ...; None when it cannot be resolved). A document
    keeps its files in order with their sentence counts, so a sentence's
    position in its field gives its file."""
    ids = [str(r) for r in results]
    res = es.mget(index=config.FULLTEXT_ELASTICSEARCH_INDEX, body={"ids": ids},
                  _source=["files", *SENTENCE_FIELDS])
    for doc in res["docs"]:
        if not doc.get("found"):
            continue
        source = doc["_source"]
        file_of: Dict[Tuple[str, str], Dict[str, Any]] = {}
        for field_name, file_class in (("sentences", MAIN_MD_CLASS), ("supplement_sentences", SUPPLEMENT_MD_CLASS)):
            position = 0
            field_sentences = source.get(field_name, [])
            for md_file in [f for f in source.get("files", []) if f.get("file_class") == file_class]:
                for sentence in field_sentences[position:position + md_file.get("sentence_count", 0)]:
                    file_of.setdefault((field_name, sentence), md_file)
                position += md_file.get("sentence_count", 0)
        for passage in results[int(doc["_id"])]["passages"]:
            md_file = file_of.get((passage["field"], passage.pop("raw")))
            if md_file:
                passage["file"] = {"display_name": md_file.get("display_name"),
                                   # only Markdown files are indexed (is_fulltext_md)
                                   "file_extension": "md",
                                   "file_class": md_file.get("file_class"),
                                   "referencefile_id": md_file.get("referencefile_id")}
            passage.pop("field", None)
    md_ids = [p["file"]["referencefile_id"] for r in results.values() for p in r["passages"] if p.get("file")]
    if not md_ids:
        return
    from agr_literature_service.api.crud.referencefile_crud import sources_of_converted_files
    from agr_literature_service.api.database.main import SessionLocal
    try:
        with SessionLocal() as db:
            sources = sources_of_converted_files(db, md_ids)
    except Exception as e:  # the links are a convenience: never fail the search for them
        logger.warning("Could not resolve the source files of full-text passages: %s", e)
        return
    for r in results.values():
        for passage in r["passages"]:
            if passage.get("file"):
                src = sources.get(passage["file"]["referencefile_id"])
                passage["file"]["source"] = None if src is None else {
                    k: src[k] for k in ("referencefile_id", "display_name", "file_class", "file_extension")}


def _window(sentence: str, marks: List[Mark], width: int = PASSAGE_MAX_CHARS) -> Tuple[str, List[Mark]]:
    """A long sentence (often table text or a figure legend) cut to about width
    characters, with the match offsets moved to the cut. The cut is placed where
    it shows the most different matches (each keyword, each category condition),
    the earliest such place; e.g. both the gene and "localization", not only the
    first of several gene names."""
    if len(sentence) <= width or not marks:
        return sentence, marks

    def kind(mark: Mark) -> str:
        return mark[2] or sentence[mark[0]:mark[1]].lower()

    def start_for(position: int) -> int:
        return max(0, min(position - width // 3, len(sentence) - width))

    start, best = 0, -1
    for position in sorted({m[0] for m in marks}):
        candidate = start_for(position)
        shown = len({kind(m) for m in marks if m[0] >= candidate and m[1] <= candidate + width})
        if shown > best:
            start, best = candidate, shown
    end = start + width
    cut = sentence[start:end]
    moved = [(a - start, b - start, c) for a, b, c in marks if a >= start and b <= end]
    prefix = "\u2026 " if start > 0 else ""
    suffix = " \u2026" if end < len(sentence) else ""
    return prefix + cut + suffix, [(a + len(prefix), b + len(prefix), c) for a, b, c in moved]


def _passage_text(sentence: str, marks: List[Mark]) -> Dict[str, str]:
    """The passage's marked text; for a sentence cut to PASSAGE_MAX_CHARS, also
    the whole sentence marked, which the client shows on request."""
    text_part, text_marks = _window(sentence, marks)
    out = {"text": _mark(text_part, text_marks)}
    if text_part != sentence:
        out["full_text"] = _mark(sentence, marks)
    return out


def _check_batch(plan: FulltextPlan, check: SentenceCheck, batch: List[int],
                 sentences: Dict[int, List[Tuple[str, str]]],
                 category_names: Dict[int, List[List[str]]], limit: Optional[int]) -> Dict[int, Dict[str, Any]]:
    out: Dict[int, Dict[str, Any]] = {}
    for ref_id in batch:
        if plan.categories and ref_id not in category_names:
            continue  # no tagged entity of a selected type / topic: cannot match
        per_paper = [name_index(tokenize(n) for n in names) for names in category_names.get(ref_id, [])]
        passages: List[Dict[str, str]] = []
        count = 0
        for field_name, sentence in sentences.get(ref_id, []):
            marks = check.match(sentence, per_paper, want_marks=limit != 0)
            if marks is None:
                continue
            count += 1
            if limit is None or len(passages) < limit:
                passages.append({**_passage_text(sentence, marks),
                                 "source": "main" if field_name == "sentences" else "supplement",
                                 # for attach_passage_files, removed there
                                 "raw": sentence, "field": field_name})
        if count:
            out[ref_id] = {"count": count, "passages": passages}
    return out


def paper_scope_passages(curies: List[str], plan: FulltextPlan) -> Dict[str, List[Dict[str, Any]]]:
    """Matching sentences of these papers for a full-text (whole paper) search,
    each with the file it comes from. Besides the keywords, the selected specific
    entities and the paper's own entities under the selected entity types /
    topics are highlighted; sentences meeting the most conditions come first.
    Papers without full text (matched on title/abstract only) get none."""
    if not curies or not plan.keywords:
        return {}
    es = get_fulltext_es()
    res = es.search(index=config.FULLTEXT_ELASTICSEARCH_INDEX,
                    body={"query": {"terms": {"curie": curies}}, "_source": False,
                          "docvalue_fields": ["curie"], "size": len(curies)})
    curie_to_ref = {hit["fields"]["curie"][0]: int(hit["_id"]) for hit in res["hits"]["hits"]}
    if not curie_to_ref:
        return {}
    ref_ids = list(curie_to_ref.values())
    category_names: Dict[int, List[List[str]]] = {}
    if plan.categories:
        from agr_literature_service.api.database.main import SessionLocal
        with SessionLocal() as db:
            category_names = _category_names(db, plan, ref_ids, {})
    keyword_indexes = [name_index([tokenize(k)]) for k in plan.keywords]
    specific_indexes: List[Tuple[NameIndex, Optional[str]]] = [
        (name_index(tokenize(n) for n in (c.names or c.entities)), None) for c in plan.specific]
    sentences = _fetch_matching_sentences(es, ref_ids, _anchor_highlight_query(plan.keywords, [], plan.fields),
                                          plan.fields)
    results: Dict[int, Dict[str, Any]] = {}
    for ref_id, found in sentences.items():
        entity_indexes = specific_indexes + [(name_index(tokenize(n) for n in names), category_class(i))
                                             for i, names in enumerate(category_names.get(ref_id, []))]
        ranked = []
        for field_name, sentence in found:
            spans = _token_spans(sentence)
            tokens = [t[0] for t in spans]
            marks: List[Mark] = []
            keywords_found = entities_found = 0
            for index in keyword_indexes:
                hits = _matches_at(tokens, index)
                keywords_found += bool(hits)
                marks.extend((spans[a][1], spans[b - 1][2], None) for a, b in hits)
            if not marks:
                continue
            for index, css_class in entity_indexes:
                hits = _matches_at(tokens, index)
                entities_found += bool(hits)
                marks.extend((spans[a][1], spans[b - 1][2], css_class) for a, b in hits)
            ranked.append((keywords_found + entities_found, field_name, sentence, marks))
        ranked.sort(key=lambda r: -r[0])
        passages = []
        for _, field_name, sentence, marks in ranked[:PASSAGES_PER_HIT]:
            passages.append({**_passage_text(sentence, marks),
                             "source": "main" if field_name == "sentences" else "supplement",
                             "raw": sentence, "field": field_name})
        if passages:
            results[ref_id] = {"count": len(ranked), "passages": passages}
    if results:
        attach_passage_files(es, results)
    by_ref = {r: c for c, r in curie_to_ref.items()}
    return {by_ref[r]: v["passages"] for r, v in results.items()}
