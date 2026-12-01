from datetime import UTC, datetime
from http import HTTPStatus

import pytest
from fastapi.testclient import TestClient
from sqlmodel import Session

from app.models import (
    Collection,
    FamilyDocument,
    FamilyDocumentStatus,
    FamilyPublic,
    Language,
    PhysicalDDocumentLanguageLink,
    PhysicalDocument,
    Slug,
)
from app.router import APIListResponse, ConceptPublic


def test_returns_a_list_of_concepts_we_have_data_for(
    client: TestClient, session: Session, make_family
):
    import_id = 1
    (corpus_type, corpus, family, family_document, physical_document) = make_family(
        import_id
    )

    session.add(corpus_type)
    session.add(corpus)
    session.add(family)
    session.add(family_document)
    session.add(physical_document)

    session.commit()

    response = client.get("/families/concepts")

    assert response.status_code == HTTPStatus.OK
    response = APIListResponse[ConceptPublic].model_validate(response.json())
    assert response.data[0].id == "test concepts 1"
    assert response.data[1].id == "test concepts 2"


def test_does_not_include_duplicate_concepts_in_the_response(
    client: TestClient, session: Session, make_family
):
    import_id1 = 1
    (corpus_type1, corpus1, family1, _, _) = make_family(import_id1)
    # add another family with the same concepts
    import_id2 = 2
    (corpus_type2, corpus2, family2, _, _) = make_family(import_id2)

    session.add(corpus_type1)
    session.add(corpus_type2)
    session.add(corpus1)
    session.add(corpus2)
    session.add(family1)
    session.add(family2)

    session.commit()

    response = client.get("/families/concepts")

    assert response.status_code == HTTPStatus.OK
    response = APIListResponse[ConceptPublic].model_validate(response.json())
    expected_number_of_concepts = 2
    assert len(response.data) == expected_number_of_concepts
    assert response.data[0].id == "test concepts 1"
    assert response.data[1].id == "test concepts 2"


@pytest.mark.parametrize("relation", [None, ""])
def test_does_not_include_concepts_with_no_relation(
    client: TestClient, session: Session, make_family, relation
):
    import_id = 1
    (corpus_type, corpus, family, _, _) = make_family(import_id)
    family.concepts = {
        "id": "test concepts 1",
        "ids": [],
        "type": "legal_entity",
        "relation": relation,
        "preferred_label": "test concept 1",
    }

    session.add(corpus_type)
    session.add(corpus)
    session.add(family)

    session.commit()

    response = client.get("/families/concepts")

    assert response.status_code == HTTPStatus.OK
    response = APIListResponse[ConceptPublic].model_validate(response.json())
    assert not response.data


@pytest.mark.parametrize("preferred_label", [None, ""])
def test_does_not_include_concepts_with_no_concept_preferred_label(
    client: TestClient, session: Session, make_family, preferred_label
):
    import_id = 1
    (corpus_type, corpus, family, _, _) = make_family(import_id)
    family.concepts = {
        "id": "test concepts 1",
        "ids": [],
        "type": "legal_entity",
        "relation": "category",
        "preferred_label": preferred_label,
    }

    session.add(corpus_type)
    session.add(corpus)
    session.add(family)

    session.commit()

    response = client.get("/families/concepts")

    assert response.status_code == HTTPStatus.OK
    response = APIListResponse[ConceptPublic].model_validate(response.json())
    assert not response.data


def test_returns_a_list_of_concepts_ordered_by_relation_and_then_preferred_label(
    client: TestClient, session: Session, make_family
):
    import_id = 1
    (corpus_type, corpus, family, family_document, physical_document) = make_family(
        import_id
    )
    family.concepts = (
        {
            "id": "test concepts 3",
            "ids": [],
            "type": "legal_entity",
            "relation": "jurisdiction",
            "preferred_label": "test concept 3",
        },
        {
            "id": "test concepts 1",
            "ids": [],
            "type": "legal_entity",
            "relation": "jurisdiction",
            "preferred_label": "test concept 1",
        },
        {
            "id": "test concepts 2",
            "ids": [],
            "type": "legal_entity",
            "relation": "category",
            "preferred_label": "test concept 2",
        },
    )

    session.add(corpus_type)
    session.add(corpus)
    session.add(family)
    session.add(family_document)
    session.add(physical_document)

    session.commit()

    response = client.get("/families/concepts")

    assert response.status_code == HTTPStatus.OK
    response = APIListResponse[ConceptPublic].model_validate(response.json())
    assert response.data[0].relation == "category"
    assert response.data[0].id == "test concepts 2"

    assert response.data[1].relation == "jurisdiction"
    assert response.data[1].id == "test concepts 1"

    assert response.data[2].relation == "jurisdiction"
    assert response.data[2].id == "test concepts 3"


def test_concepts_with_the_same_relation_and_preferred_label_are_included_in_the_response_if_subconcept_of_labels_is_different(
    client: TestClient, session: Session, make_family
):
    import_id = 1
    (corpus_type, corpus, family, _, _) = make_family(import_id)
    concept_base = {
        "id": "test concepts 1",
        "ids": [],
        "type": "legal_entity",
        "relation": "jurisdiction",
        "preferred_label": "test concept 1",
    }
    family.concepts = [
        {**concept_base, "subconcept_of_labels": ["parent concept 1"]},
        {**concept_base, "subconcept_of_labels": ["parent concept 2"]},
    ]

    session.add(corpus_type)
    session.add(corpus)
    session.add(family)

    session.commit()

    response = client.get("/families/concepts")

    assert response.status_code == HTTPStatus.OK
    response = APIListResponse[ConceptPublic].model_validate(response.json())
    expected_number_of_concepts = 2
    assert len(response.data) == expected_number_of_concepts

    assert response.data[0].id == concept_base["id"]
    assert response.data[0].relation == concept_base["relation"]
    assert response.data[0].subconcept_of_labels == ["parent concept 1"]

    assert response.data[1].id == concept_base["id"]
    assert response.data[1].relation == concept_base["relation"]
    assert response.data[1].subconcept_of_labels == ["parent concept 2"]


def test_concepts_excludes_families_with_only_deleted_documents_when_exclude_deleted_is_true(
    client: TestClient, session: Session, make_family
):
    import_id = 1
    (corpus_type, corpus, family, family_document, physical_document) = make_family(
        import_id
    )
    family_document.document_status = FamilyDocumentStatus.DELETED
    session.add(corpus_type)
    session.add(corpus)
    session.add(family)
    session.add(family_document)
    session.add(physical_document)
    session.commit()

    response = client.get("/families/concepts?exclude_deleted=true")
    assert response.status_code == HTTPStatus.OK
    response = APIListResponse[ConceptPublic].model_validate(response.json())
    assert not response.data


def test_concepts_includes_family_when_at_least_one_document_is_not_deleted(
    client: TestClient, session: Session, make_family
):
    import_id = 1
    (corpus_type, corpus, family, family_document, physical_document) = make_family(
        import_id
    )
    family_document.document_status = FamilyDocumentStatus.DELETED

    # Add a second non-deleted document to the same family
    physical_document_2 = PhysicalDocument(
        id=2,
        title="Test Physical Document 2",
        source_url="https://example.com/test-physical-document-2",
        md5_sum="test_md5_sum_2",
        cdn_object="https://cdn.example.com/test-physical-document-2",
        content_type="application/pdf",
    )
    family_document_2 = FamilyDocument(
        import_id="family_document_2",
        variant_name="MAIN",
        document_status=FamilyDocumentStatus.CREATED,
        family_import_id=f"family_{import_id}",
        physical_document_id=2,
        valid_metadata={},
        last_modified=datetime.now(UTC),
    )

    session.add(corpus_type)
    session.add(corpus)
    session.add(family)
    session.add(family_document)
    session.add(physical_document)
    session.add(physical_document_2)
    session.add(family_document_2)
    session.commit()

    expected_number_of_concepts = 2

    response = client.get("/families/concepts?exclude_deleted=true")
    assert response.status_code == HTTPStatus.OK
    response = APIListResponse[ConceptPublic].model_validate(response.json())
    assert len(response.data) == expected_number_of_concepts


def test_read_families_by_import_ids(client: TestClient, session: Session, make_family):
    """Test fetching families by import IDs list."""
    import_id1 = 1
    import_id2 = 2
    import_id3 = 3

    (corpus_type1, corpus1, family1, _, _) = make_family(import_id1)
    (corpus_type2, corpus2, family2, _, _) = make_family(import_id2)
    (corpus_type3, corpus3, family3, _, _) = make_family(import_id3)

    session.add(corpus_type1)
    session.add(corpus_type2)
    session.add(corpus_type3)
    session.add(corpus1)
    session.add(corpus2)
    session.add(corpus3)
    session.add(family1)
    session.add(family2)
    session.add(family3)
    session.commit()

    response = client.get("/families/?import_id=family_1&import_id=family_3")

    assert response.status_code == HTTPStatus.OK
    result = APIListResponse[FamilyPublic].model_validate(response.json())
    expected_number_of_families = 2
    assert len(result.data) == expected_number_of_families
    assert result.page == 1
    assert result.total == expected_number_of_families

    import_ids = [family.import_id for family in result.data]
    assert "family_1" in import_ids
    assert "family_3" in import_ids
    assert "family_2" not in import_ids


def test_read_families_by_import_ids_with_corpus_filter(
    client: TestClient, session: Session, make_family
):
    """Test fetching families by import IDs combined with corpus filter."""
    import_id1 = 1
    import_id2 = 2
    import_id3 = 3

    (corpus_type1, corpus1, family1, _, _) = make_family(import_id1)
    (corpus_type2, corpus2, family2, _, _) = make_family(import_id2)
    (corpus_type3, corpus3, family3, _, _) = make_family(import_id3)

    session.add(corpus_type1)
    session.add(corpus_type2)
    session.add(corpus_type3)
    session.add(corpus1)
    session.add(corpus2)
    session.add(corpus3)
    session.add(family1)
    session.add(family2)
    session.add(family3)
    session.commit()

    # Request family_1 and family_2, but filter by corpus_1
    # Only family_1 should be returned
    response = client.get(
        "/families/?import_id=family_1&import_id=family_2&corpus.import_id=corpus_1"
    )

    assert response.status_code == HTTPStatus.OK
    result = APIListResponse[FamilyPublic].model_validate(response.json())
    assert len(result.data) == 1
    assert result.data[0].import_id == "family_1"


def test_read_families_by_import_ids_empty_result(
    client: TestClient, session: Session, make_family
):
    """Test fetching families with non-existent import IDs."""
    import_id1 = 1
    (corpus_type1, corpus1, family1, _, _) = make_family(import_id1)

    session.add(corpus_type1)
    session.add(corpus1)
    session.add(family1)
    session.commit()

    response = client.get("/families/?import_id=nonexistent_1&import_id=nonexistent_2")

    assert response.status_code == HTTPStatus.OK
    result = APIListResponse[FamilyPublic].model_validate(response.json())
    assert len(result.data) == 0
    assert result.total == 0


def test_read_family_excludes_deleted_documents(
    client: TestClient, session: Session, make_family
):
    """Families endpoint should not return deleted documents."""
    import_id = 1
    (corpus_type, corpus, family, family_document, physical_document) = make_family(
        import_id
    )

    # Mark the existing document as deleted and add a new non-deleted one
    family_document.document_status = FamilyDocumentStatus.DELETED

    session.add(corpus_type)
    session.add(corpus)
    session.add(family)
    session.add(family_document)
    session.add(physical_document)
    session.commit()

    response = client.get(f"/families/{family.import_id}")

    assert response.status_code == HTTPStatus.GONE


def test_read_family_returns_410_when_all_documents_are_deleted(
    client: TestClient, session: Session, make_family
):
    """Families endpoint should return 410 when all documents are deleted."""
    import_id = 1
    (corpus_type, corpus, family, family_document, physical_document) = make_family(
        import_id
    )

    family_document.document_status = FamilyDocumentStatus.DELETED

    session.add(corpus_type)
    session.add(corpus)
    session.add(family)
    session.add(family_document)
    session.add(physical_document)
    session.commit()

    response = client.get(f"/families/{family.import_id}")

    assert response.status_code == HTTPStatus.GONE


@pytest.mark.parametrize(
    ("sources", "expected"),
    [
        ([("swe", "MODEL"), ("zho", "MODEL"), ("zho", "USER")], ["zho"]),
        ([("swe", "MODEL")], ["swe"]),
        ([("zho", "MODEL"), ("swe", "MODEL")], ["swe", "zho"]),
        ([("zho", "USER"), ("swe", "USER")], ["swe", "zho"]),
    ],
    ids=[
        "user entered over detected",
        "detected when none entered",
        "several detected",
        "several user entered",
    ],
)
def test_read_family_prefers_user_entered_document_languages(
    client: TestClient,
    session: Session,
    make_family,
    sources: list[tuple[str, str]],
    expected: list[str],
):
    (corpus_type, corpus, family, family_document, physical_document) = make_family(1)
    languages = {
        "zho": Language(
            id=1, language_code="zho", part1_code="zh", part2_code="chi", name="Chinese"
        ),
        "swe": Language(
            id=2, language_code="swe", part1_code="sv", part2_code="swe", name="Swedish"
        ),
    }
    physical_document.unparsed_language_links = [
        PhysicalDDocumentLanguageLink(
            language_id=languages[code].id,
            document_id=physical_document.id,
            source=source,
            visible=False,
            language=languages[code],
        )
        for code, source in sources
    ]

    session.add_all([corpus_type, corpus, family, family_document, physical_document])
    session.commit()

    response = client.get(f"/families/{family.import_id}")

    assert response.status_code == HTTPStatus.OK
    [document] = response.json()["data"]["documents"]
    assert document["languages"] == expected
    assert document["language"] == expected[0]


@pytest.mark.parametrize(
    ("slugs", "expected"),
    [
        (
            [
                ("older-slug", datetime(2024, 1, 1)),
                ("newer-slug", datetime(2025, 1, 1)),
            ],
            "newer-slug",
        ),
        (
            [
                ("newer-slug", datetime(2025, 1, 1)),
                ("older-slug", datetime(2024, 1, 1)),
            ],
            "newer-slug",
        ),
        (
            [("tied-b", datetime(2024, 1, 9)), ("tied-a", datetime(2024, 1, 9))],
            "tied-a",
        ),
    ],
)
def test_read_document_returns_newest_slug_with_name_as_tie_breaker(
    client: TestClient,
    session: Session,
    make_family,
    slugs: list[tuple[str, datetime]],
    expected: str,
):
    (corpus_type, corpus, family, family_document, physical_document) = make_family(1)
    family_document.unparsed_slug = [
        Slug(
            name=name,
            family_import_id=None,
            family_document_import_id=family_document.import_id,
            collection_import_id=None,
            created=created,
        )
        for name, created in slugs
    ]

    session.add_all([corpus_type, corpus, family, family_document, physical_document])
    session.commit()
    # Reload the slugs from the DB so the relationship's order_by is applied
    session.expire(family_document, ["unparsed_slug"])

    response = client.get(f"/families/documents/{family_document.import_id}")

    assert response.status_code == HTTPStatus.OK
    assert response.json()["data"]["slug"] == expected


def test_read_family_uses_name_as_slug_tie_breaker(
    client: TestClient, session: Session, make_family
):
    (corpus_type, corpus, family, family_document, physical_document) = make_family(1)
    tied = datetime(2024, 1, 9)
    family.unparsed_slug = [
        Slug(
            name="family-slug-b",
            family_import_id=family.import_id,
            family_document_import_id=None,
            collection_import_id=None,
            created=tied,
        ),
        Slug(
            name="family-slug-a",
            family_import_id=family.import_id,
            family_document_import_id=None,
            collection_import_id=None,
            created=tied,
        ),
    ]

    session.add_all([corpus_type, corpus, family, family_document, physical_document])
    session.commit()
    # Reload the slugs from the DB so the relationship's order_by is applied
    session.expire(family, ["unparsed_slug"])

    response = client.get(f"/families/{family.import_id}")

    assert response.status_code == HTTPStatus.OK
    assert response.json()["data"]["slug"] == "family-slug-a"


def test_read_collection_uses_name_as_slug_tie_breaker(
    client: TestClient, session: Session
):
    tied = datetime(2024, 1, 9)
    collection = Collection(
        import_id="collection_1",
        title="Test collection",
        description="Test collection",
        valid_metadata={},
    )
    collection.unparsed_slug = [
        Slug(
            name="collection-slug-b",
            family_import_id=None,
            family_document_import_id=None,
            collection_import_id=collection.import_id,
            created=tied,
        ),
        Slug(
            name="collection-slug-a",
            family_import_id=None,
            family_document_import_id=None,
            collection_import_id=collection.import_id,
            created=tied,
        ),
    ]

    session.add(collection)
    session.commit()
    # Reload the slugs from the DB so the relationship's order_by is applied
    session.expire(collection, ["unparsed_slug"])

    response = client.get(f"/families/collections/{collection.import_id}")

    assert response.status_code == HTTPStatus.OK
    assert response.json()["data"]["slug"] == "collection-slug-a"
