from pathlib import Path

import yaml

MODEL_PATH = (
    Path(__file__).resolve().parents[1]
    / "analytics"
    / "models"
    / "dimensional_model.yaml"
)

with MODEL_PATH.open() as file:
    model = yaml.safe_load(file)


def test_dimensions_exist():
    assert len(model["dimensions"]) == 4


def test_facts_exist():
    assert len(model["facts"]) == 2


def test_primary_keys():
    for table in [
        *model["dimensions"].values(),
        *model["facts"].values()
    ]:
        keys = table["primary_key"]

        if isinstance(keys, str):
            keys = [keys]

        for key in keys:
            assert key in table["columns"]


def test_foreign_keys():
    for fact in model["facts"].values():

        for column, reference in fact.get(
            "foreign_keys", {}
        ).items():

            dimension, key = reference.split(".")

            assert column in fact["columns"]

            assert dimension in model["dimensions"]

            assert key in model["dimensions"][
                dimension
            ]["columns"]


def test_grain_defined():
    for table in [
        *model["dimensions"].values(),
        *model["facts"].values()
    ]:
        assert table.get("grain")