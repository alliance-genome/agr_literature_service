"""PubMed baseline/update files in the current format and in the format NLM uses
from the 2027 baseline (SCRUM-7056): a root tag with namespace declarations,
indented DeleteCitation lines and ASCII output with character references."""
import xml.etree.ElementTree as ET

import pytest

from agr_literature_service.lit_processing.data_ingest.utils.file_processing_utils import \
    get_deleted_pmids, get_record_pmid, split_pubmed_file
from agr_literature_service.lit_processing.end_of_year_update.parse_pubmed_baseline import pmid_xml

DOCTYPE = ('<!DOCTYPE PubmedArticleSet PUBLIC "-//NLM//DTD PubMedArticle, 1st January 2025//EN" '
           '"https://dtd.nlm.nih.gov/ncbi/pubmed/out/pubmed_250101.dtd">')

CURRENT = f"""<?xml version="1.0" encoding="utf-8"?>
{DOCTYPE}
<PubmedArticleSet>
<PubmedArticle>
<MedlineCitation Status="MEDLINE" IndexingMethod="Manual" Owner="NLM">
<PMID Version="1">11687030</PMID>
<Article><ArticleTitle>Café genes</ArticleTitle></Article>
<CommentsCorrectionsList><CommentsCorrections RefType="ErratumIn">
<PMID Version="1">99999999</PMID></CommentsCorrections></CommentsCorrectionsList>
</MedlineCitation>
</PubmedArticle>
<PubmedArticle>
<MedlineCitation Status="MEDLINE" Owner="NLM">
<PMID Version="1">11687031</PMID>
</MedlineCitation>
</PubmedArticle>
<DeleteCitation>
<PMID Version="1">41433077</PMID>
<PMID Version="1">41650984</PMID>
</DeleteCitation>
</PubmedArticleSet>
"""

NEW = f"""<?xml version="1.0" encoding="ascii"?>
{DOCTYPE}
<PubmedArticleSet xmlns:xlink="http://www.w3.org/1999/xlink" xmlns:mml="http://www.w3.org/1998/Math/MathML">
  <PubmedArticle>
    <MedlineCitation Status="MEDLINE" Owner="NLM" IndexingMethod="Manual">
      <PMID Version="1">6877</PMID>
      <Article>
        <ArticleTitle>Caf&#233; genes <mml:math><mml:mi>x</mml:mi></mml:math></ArticleTitle>
      </Article>
    </MedlineCitation>
  </PubmedArticle>
  <PubmedArticle>
    <MedlineCitation Status="MEDLINE" Owner="NLM">
      <PMID Version="1">6878</PMID>
    </MedlineCitation>
  </PubmedArticle>
  <DeleteCitation>
    <PMID Version="1">27879198</PMID>
    <PMID Version="1">38647495</PMID>
  </DeleteCitation>
</PubmedArticleSet>
"""


@pytest.mark.parametrize("content, pmids, deleted", [
    (CURRENT, ["11687030", "11687031"], ["41433077", "41650984"]),
    (NEW, ["6877", "6878"], ["27879198", "38647495"]),
])
def test_both_formats_give_the_articles_and_deletions(content, pmids, deleted):
    header, root_tag, records, end_of_content = split_pubmed_file(content)
    assert header.startswith("<?xml") and header.rstrip().endswith(".dtd\">")
    assert root_tag.startswith("<PubmedArticleSet")
    assert [get_record_pmid(record) for record in records] == pmids
    assert get_deleted_pmids(end_of_content) == deleted


def test_new_root_tag_keeps_its_namespaces():
    _header, root_tag, _records, _end = split_pubmed_file(NEW)
    assert 'xmlns:mml="http://www.w3.org/1998/Math/MathML"' in root_tag


def test_comments_corrections_pmid_is_not_the_article_pmid():
    _header, _root_tag, records, _end = split_pubmed_file(CURRENT)
    assert get_record_pmid(records[0]) == "11687030"


def test_baseline_file_without_deletions():
    _header, _root_tag, records, end_of_content = split_pubmed_file(
        CURRENT.split("<DeleteCitation>")[0] + "</PubmedArticleSet>\n")
    assert len(records) == 2
    assert get_deleted_pmids(end_of_content) == []


def test_not_a_pubmed_file():
    with pytest.raises(ValueError):
        split_pubmed_file("<html><body>Service unavailable</body></html>")


@pytest.mark.parametrize("content, title", [
    (CURRENT, "Café genes"),
    (NEW, "Café genes x"),
])
def test_per_pmid_baseline_file_parses(content, title):
    header, root_tag, records, _end = split_pubmed_file(content)
    xml = pmid_xml(header.replace("\n", ""), root_tag, records[0])
    root = ET.fromstring(xml.encode("utf-8"))  # mml: prefixes must be declared
    assert root.tag == "PubmedArticleSet"
    assert "".join(root.find(".//ArticleTitle").itertext()).strip() == title
