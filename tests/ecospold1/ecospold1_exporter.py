from pathlib import Path

import pytest
from lxml import etree
from stats_arrays import (
    LognormalUncertainty,
    NormalUncertainty,
    TriangularUncertainty,
    UniformUncertainty,
)

from bw2io.export.ecospold1 import Ecospold1Exporter
from bw2io.extractors.ecospold1 import Ecospold1DataExtractor

FIXTURES = Path(__file__).parent.parent / "fixtures" / "ecospold1"
ABS = (
    FIXTURES
    / "Acrylonitrile-butadiene-styrene copolymer (ABS), resin, at plant CTR.xml"
)
NAMESPACE = {"es": "http://www.EcoInvent.org/EcoSpold01"}


def roundtrip(node, tmp_path):
    """Write `node`, and read it back; reading validates against the schema."""
    exporter = Ecospold1Exporter()
    exporter.add_dataset(node)
    filepath = tmp_path / "export.xml"
    exporter.write_to_file(filepath)
    (result,) = Ecospold1DataExtractor.extract(filepath, "db", use_mp=False)
    return result


def make_node(**exchange):
    return {
        "name": "process",
        "unit": "kilogram",
        "references": [
            {
                "identifier": 5,
                "authors": ["Someone"],
                "year": 2000,
                "title": "Something",
                "place_of_publication": "Somewhere",
            }
        ],
        "authors": {
            "data_entry": {"identifier": 3},
            "people": [
                {
                    "identifier": 3,
                    "name": "Someone",
                    "address": "Somewhere",
                    "company": "ABC",
                    "country": "CH",
                }
            ],
        },
        "exchanges": [
            {"name": "flow", "unit": "kilogram", "amount": 3.0, "type": "technosphere"}
            | exchange
        ],
    }


def test_roundtrip_fixture(tmp_path):
    (given,) = Ecospold1DataExtractor.extract(ABS, "db", use_mp=False)
    result = roundtrip(given, tmp_path)

    assert result["authors"]["data_entry"] == given["authors"]["data_entry"]
    assert len(result["exchanges"]) == len(given["exchanges"])
    for before, after in zip(given["exchanges"], result["exchanges"]):
        for field in ("name", "type", "categories", "unit", "uncertainty type"):
            assert after[field] == before[field]
        assert after["amount"] == pytest.approx(before["amount"], rel=1e-4)


@pytest.mark.parametrize(
    "category,group,code",
    [("resource", "inputGroup", "4"), ("air", "outputGroup", "4")],
)
def test_biosphere_group(category, group, code):
    exporter = Ecospold1Exporter()
    exporter.add_dataset(make_node(type="biosphere", categories=(category, "foo")))
    (element,) = etree.fromstring(exporter.bytes).xpath(
        "//es:exchange/es:inputGroup|//es:exchange/es:outputGroup",
        namespaces=NAMESPACE,
    )
    assert element.tag.endswith(group)
    assert element.text == code


@pytest.mark.parametrize(
    "uncertainty",
    [
        {
            "uncertainty type": LognormalUncertainty.id,
            "loc": 1.0986123,
            "scale": 0.1,
        },
        {"uncertainty type": NormalUncertainty.id, "loc": 3.0, "scale": 0.5},
        {
            "uncertainty type": TriangularUncertainty.id,
            "loc": 3.0,
            "minimum": 0.0,
            "maximum": 6.0,
        },
        {"uncertainty type": UniformUncertainty.id, "minimum": 0.0, "maximum": 6.0},
        {
            "amount": -3.0,
            "uncertainty type": UniformUncertainty.id,
            "minimum": -6.0,
            "maximum": 0.0,
        },
    ],
)
def test_roundtrip_uncertainty(uncertainty, tmp_path):
    (exchange,) = roundtrip(make_node(**uncertainty), tmp_path)["exchanges"]
    for key, value in uncertainty.items():
        assert exchange[key] == pytest.approx(value, rel=1e-5)


def test_export_without_references():
    node = make_node()
    del node["references"]
    exporter = Ecospold1Exporter()
    exporter.add_dataset(node)
    (element,) = etree.fromstring(exporter.bytes).xpath(
        "//es:dataEntryBy", namespaces=NAMESPACE
    )
    assert element.get("person") == "3"


def test_roundtrip_references(tmp_path):
    node = make_node(source_reference=5, pages=12)
    result = roundtrip(node, tmp_path)
    assert result["authors"]["data_entry"]["name"] == "Someone"
    assert result["references"][0]["identifier"] == 5
    assert result["exchanges"][0]["source_reference"] == 5
