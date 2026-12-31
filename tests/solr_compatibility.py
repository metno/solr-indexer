"""Exercise the installed indexer against a disposable SolrCloud collection."""

import argparse
import os
import shutil
import subprocess
import sys
import sysconfig
import tempfile
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import requests
import yaml
from lxml import etree

FIXTURES = Path(__file__).parent / "input-files"
NAMESPACE = {"mmd": "http://www.met.no/schema/mmd"}
NEGATIVE_REASONS = {
    "mmd_invalid_bad_dataset_production_status.xml": "non-controlled value: DefinitelyInvalidStatus",
    "mmd_invalid_date.xml": "Missing temporal_extent_start_date field",
    "mmd_invalid_missing_dataset_production_status.xml": (
        "check_mmd missing required mmd:dataset_production_status"
    ),
    "mmd_invalid_wrong_dataset_status.xml": "non-controlled value: DefentlyWrong",
    "mmd_invalid_wrong_temporal_order.xml": "Invalid temporal extent range",
}
KNOWN_ACCEPTED = {"mmd_invalid_missing_keywords.xml"}


def fixture_ids(directory: Path) -> dict[str, str]:
    files = sorted(directory.glob("*.xml"))
    if not files:
        raise ValueError(f"No XML fixtures found in {directory}")
    identifiers = {}
    parser = etree.XMLParser(resolve_entities=False, no_network=True)
    for path in files:
        root = etree.parse(str(path), parser)
        values = root.xpath("/mmd:mmd/mmd:metadata_identifier/text()", namespaces=NAMESPACE)
        if len(values) != 1 or not values[0].strip():
            raise ValueError(f"Expected one nonempty metadata identifier in {path}")
        identifiers[path.name] = values[0].strip()
    if len(set(identifiers.values())) != len(identifiers):
        raise ValueError(f"Duplicate metadata identifiers in {directory}")
    return identifiers


def solr_id(identifier: str) -> str:
    return identifier.translate(str.maketrans(":/.?", "----"))


def request_json(method: str, url: str, **kwargs: Any) -> dict[str, Any]:
    response = requests.request(method, url, timeout=30, **kwargs)
    response.raise_for_status()
    payload = response.json()
    if not isinstance(payload, dict):
        raise RuntimeError("Solr returned a non-object JSON response")
    if payload.get("responseHeader", {}).get("status") != 0:
        raise RuntimeError(f"Solr request failed: {payload}")
    return payload


def clear_collection(url: str) -> None:
    request_json(
        "POST", f"{url}/update", params={"commit": "true"}, json={"delete": {"query": "*:*"}}
    )
    if query_documents(url):
        raise RuntimeError("Collection was not empty after deletion")


def commit_collection(url: str) -> None:
    request_json(
        "POST",
        f"{url}/update",
        params={"wt": "json", "omitHeader": "false"},
        json={"commit": {"waitSearcher": True}},
    )


def query_documents(url: str) -> list[dict[str, Any]]:
    payload = request_json(
        "GET",
        f"{url}/select",
        params={
            "q": "*:*",
            "fl": "id,metadata_identifier,title,title_no,related_dataset_id,isParent,isChild",
            "rows": 10000,
            "wt": "json",
            "omitHeader": "false",
        },
    )
    result = payload["response"]
    if not isinstance(result, dict):
        raise RuntimeError("Solr response is not an object")
    documents = result["docs"]
    if not isinstance(documents, list) or not all(isinstance(doc, dict) for doc in documents):
        raise RuntimeError("Solr response does not contain a document list")
    if result["numFound"] != len(documents):
        raise RuntimeError("Solr query returned an incomplete result set")
    return [dict(doc) for doc in documents]


def check_positive_results(identifiers: dict[str, str], documents: list[dict[str, Any]]) -> None:
    expected = {solr_id(identifier): identifier for identifier in identifiers.values()}
    if len(expected) != len(identifiers):
        raise ValueError("Fixture identifiers collide after Solr ID conversion")
    actual = {doc["id"]: doc for doc in documents}
    if len(actual) != len(documents) or set(actual) != set(expected):
        raise AssertionError(
            f"Solr document IDs differ: missing={sorted(set(expected) - set(actual))}, "
            f"unexpected={sorted(set(actual) - set(expected))}"
        )
    for identifier, original in expected.items():
        if actual[identifier].get("metadata_identifier") != original:
            raise AssertionError(f"Incorrect metadata_identifier for {identifier}")

    checks: dict[str, dict[str, Any]] = {
        "minimal_mmdv4.xml": {"title": "Title in English", "isChild": False},
        "full_mmdv4.xml": {
            "title": "Title in English",
            "title_no": "Title på norsk",
            "related_dataset_id": ["1a9e3cd3-0905-48b2-86e6-5585dcdf8cc1"],
            "isChild": True,
        },
        "mmd_related_parent_for_full_fixture.xml": {"isParent": True},
    }
    for name, fields in checks.items():
        if name not in identifiers:
            raise AssertionError(f"Required fixture is missing: {name}")
        doc = actual[solr_id(identifiers[name])]
        for field, expected_value in fields.items():
            if doc.get(field) != expected_value:
                raise AssertionError(
                    f"{name}: {field} expected {expected_value!r}, got {doc.get(field)!r}"
                )


def run_indexer(config: Path, input_flag: str, path: Path) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    env.pop("SOLR_USERNAME", None)
    env.pop("SOLR_PASSWORD", None)
    env.pop("SOLRINDEXER_LOGFILE", None)
    env["SOLRINDEXER_ASCII_ICONS"] = "1"
    env["SOLRINDEXER_LOGLEVEL"] = "INFO"
    env["SOLRINDEXER_LOG_RICH"] = "0"
    executable = shutil.which("indexdata", path=sysconfig.get_path("scripts"))
    if executable is None:
        raise FileNotFoundError("indexdata is not installed for the current Python interpreter")
    command = [
        executable,
        "-c",
        str(config),
        input_flag,
        str(path),
        "--skip-feature-type",
        "-n",
        "--threads",
        "1",
    ]
    result = subprocess.run(command, capture_output=True, text=True, env=env, timeout=300)
    print(result.stdout, end="")
    print(result.stderr, end="", file=sys.stderr)
    return result


def run(base_url: str, collection: str, vocabulary: Path) -> None:
    parsed = urlsplit(base_url)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError("Solr base URL must be an absolute HTTP(S) URL")
    if not collection or any(
        char not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-"
        for char in collection
    ):
        raise ValueError("Invalid collection name")
    if not vocabulary.is_file():
        raise FileNotFoundError(f"Vocabulary not found: {vocabulary}")
    identifiers = fixture_ids(FIXTURES)
    negatives = fixture_ids(FIXTURES / "fail")
    if set(negatives) != set(NEGATIVE_REASONS) | KNOWN_ACCEPTED:
        raise ValueError("Negative fixture list changed; classify each fixture explicitly")

    url = f"{base_url.rstrip('/')}/{collection}"
    with tempfile.TemporaryDirectory(prefix="solr-compatibility-") as directory:
        config = Path(directory) / "config.yml"
        dotenv = Path(directory) / ".env"
        dotenv.touch()
        config.write_text(
            yaml.safe_dump(
                {
                    "solrserver": base_url.rstrip("/") + "/",
                    "solrcore": collection,
                    "dotenv_path": str(dotenv),
                    "end-solr-commit": True,
                    "vocabulary-ttl-path": str(vocabulary.resolve()),
                    "skip-feature-type": True,
                }
            ),
            encoding="utf-8",
        )

        clear_collection(url)
        positive = run_indexer(config, "-d", FIXTURES)
        if positive.returncode != 0:
            raise AssertionError(f"Positive fixture indexing returned {positive.returncode}")
        if "Vocabulary loader initialized with backend: native" not in (
            positive.stdout + positive.stderr
        ):
            raise AssertionError("Native vocabulary loader did not initialize")
        commit_collection(url)
        check_positive_results(identifiers, query_documents(url))
        print(f"Verified {len(identifiers)} positive fixtures")

        for filename, identifier in negatives.items():
            clear_collection(url)
            result = run_indexer(config, "-i", FIXTURES / "fail" / filename)
            commit_collection(url)
            documents = query_documents(url)
            output = result.stdout + result.stderr
            if filename in KNOWN_ACCEPTED and result.returncode == 0:
                if len(documents) != 1 or documents[0].get("metadata_identifier") != identifier:
                    raise AssertionError(
                        f"{filename}: successful indexing did not produce the expected document"
                    )
                print(f"KNOWN FINDING: {filename} was accepted by the indexer")
                continue
            reason = NEGATIVE_REASONS.get(filename, "check_mmd missing required mmd:keywords")
            if result.returncode != 1 or reason not in output or documents:
                raise AssertionError(
                    f"{filename}: expected rejection containing {reason!r}, "
                    f"exit={result.returncode}, documents={len(documents)}"
                )
            print(f"Verified rejection of {filename}")
        clear_collection(url)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--solr-url", required=True, help="Solr base URL, ending in /solr")
    parser.add_argument("--collection", required=True, help="Disposable collection to clear")
    parser.add_argument("--vocabulary", type=Path, required=True, help="MMD vocabulary TTL")
    parser.add_argument(
        "--allow-delete",
        action="store_true",
        required=True,
        help="Confirm that the collection may be emptied",
    )
    args = parser.parse_args()
    run(args.solr_url, args.collection, args.vocabulary)


if __name__ == "__main__":
    main()
