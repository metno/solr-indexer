import subprocess

import pytest

from tests import solr_compatibility as compatibility


def test_fixture_ids_rejects_empty_directory(tmp_path):
    with pytest.raises(ValueError, match="No XML fixtures"):
        compatibility.fixture_ids(tmp_path)


def test_positive_results_reject_missing_document():
    identifiers = compatibility.fixture_ids(compatibility.FIXTURES)
    with pytest.raises(AssertionError, match="Solr document IDs differ"):
        compatibility.check_positive_results(identifiers, [])


def test_positive_results_checks_fixture_fields():
    identifiers = compatibility.fixture_ids(compatibility.FIXTURES)
    documents = [
        {"id": compatibility.solr_id(identifier), "metadata_identifier": identifier}
        for identifier in identifiers.values()
    ]
    docs_by_id = {doc["id"]: doc for doc in documents}
    docs_by_id[compatibility.solr_id(identifiers["minimal_mmdv4.xml"])].update(
        {"title": "Title in English", "isChild": False}
    )
    docs_by_id[compatibility.solr_id(identifiers["full_mmdv4.xml"])].update(
        {
            "title": "Title in English",
            "title_no": "Title på norsk",
            "related_dataset_id": ["1a9e3cd3-0905-48b2-86e6-5585dcdf8cc1"],
            "isChild": True,
        }
    )
    parent = docs_by_id[
        compatibility.solr_id(identifiers["mmd_related_parent_for_full_fixture.xml"])
    ]
    parent["isParent"] = True
    compatibility.check_positive_results(identifiers, documents)

    parent["isParent"] = False
    with pytest.raises(AssertionError, match="isParent"):
        compatibility.check_positive_results(identifiers, documents)


def test_negative_infrastructure_failure_is_not_an_expected_rejection(tmp_path, monkeypatch):
    vocabulary = tmp_path / "vocabulary.ttl"
    vocabulary.touch()
    monkeypatch.setattr(compatibility, "clear_collection", lambda url: None)
    monkeypatch.setattr(compatibility, "check_positive_results", lambda identifiers, docs: None)
    monkeypatch.setattr(compatibility, "query_documents", lambda url: [])
    results = iter(
        [
            subprocess.CompletedProcess(
                [], 0, "Vocabulary loader initialized with backend: native", ""
            ),
            subprocess.CompletedProcess([], 1, "", "Solr unavailable"),
        ]
    )
    monkeypatch.setattr(compatibility, "run_indexer", lambda *args: next(results))

    with pytest.raises(AssertionError, match="expected rejection"):
        compatibility.run("http://localhost:8983/solr", "adc", vocabulary)
