import subprocess
from pathlib import Path

import pytest

from tests import solr_compatibility as compatibility


def test_query_requests_response_header(monkeypatch):
    class Response:
        def raise_for_status(self):
            pass

        def json(self):
            return {"responseHeader": {"status": 0}, "response": {"numFound": 0, "docs": []}}

    def request(method, url, *, timeout, params):
        assert params["omitHeader"] == "false"
        return Response()

    monkeypatch.setattr(compatibility.requests, "request", request)
    assert compatibility.query_documents("http://localhost:8983/solr/adc") == []


def test_run_indexer_uses_installed_indexdata_command(tmp_path, monkeypatch):
    monkeypatch.setattr(compatibility.sysconfig, "get_path", lambda name: str(tmp_path))
    executable = tmp_path / "indexdata"
    monkeypatch.setattr(compatibility.shutil, "which", lambda command, path: str(executable))
    called = []

    def run(command, **kwargs):
        called.append(command)
        return subprocess.CompletedProcess(command, 0, "", "")

    monkeypatch.setattr(compatibility.subprocess, "run", run)
    compatibility.run_indexer(Path("config.yml"), "-d", Path("fixtures"))
    assert called == [
        [
            str(executable),
            "-c",
            "config.yml",
            "-d",
            "fixtures",
            "--skip-feature-type",
            "-n",
            "--threads",
            "1",
        ]
    ]


def test_run_indexer_executes_installed_cli(tmp_path):
    result = compatibility.run_indexer(tmp_path / "missing.yml", "-d", tmp_path)
    assert result.returncode == 1
    assert "Configuration file not found" in result.stderr


def test_commit_collection_waits_for_searcher(monkeypatch):
    calls = []

    def request(method, url, **kwargs):
        calls.append((method, url, kwargs))
        return {"responseHeader": {"status": 0}}

    monkeypatch.setattr(compatibility, "request_json", request)
    compatibility.commit_collection("http://localhost:8983/solr/adc")
    assert calls == [
        (
            "POST",
            "http://localhost:8983/solr/adc/update",
            {
                "params": {"wt": "json", "omitHeader": "false"},
                "json": {"commit": {"waitSearcher": True}},
            },
        )
    ]


def test_commits_after_each_indexer_run_before_query(tmp_path, monkeypatch):
    vocabulary = tmp_path / "vocabulary.ttl"
    vocabulary.touch()
    events = []
    monkeypatch.setattr(compatibility, "clear_collection", lambda url: events.append("clear"))
    monkeypatch.setattr(
        compatibility, "commit_collection", lambda url: events.append("commit"), raising=False
    )
    monkeypatch.setattr(compatibility, "query_documents", lambda url: events.append("query") or [])
    monkeypatch.setattr(compatibility, "check_positive_results", lambda identifiers, docs: None)
    results = iter(
        [
            subprocess.CompletedProcess(
                [], 0, "Vocabulary loader initialized with backend: native", ""
            ),
            subprocess.CompletedProcess([], 1, "", "Solr unavailable"),
        ]
    )
    monkeypatch.setattr(
        compatibility, "run_indexer", lambda *args: events.append("index") or next(results)
    )

    with pytest.raises(AssertionError, match="expected rejection"):
        compatibility.run("http://localhost:8983/solr", "adc", vocabulary)
    assert events == ["clear", "index", "commit", "query", "clear", "index", "commit", "query"]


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
    monkeypatch.setattr(compatibility, "commit_collection", lambda url: None)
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
