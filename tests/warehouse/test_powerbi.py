import json

from dashboards.powerbi import MEASURES, TABLES, build


def test_visual_fields_and_relationships_exist(tmp_path):
    build(tmp_path)
    model = json.loads(
        (tmp_path / "Enterprise.SemanticModel/model.bim").read_text(encoding="utf-8")
    )["model"]
    for table in model["tables"]:
        names = [
            field["name"].casefold() for key in ("columns", "measures") for field in table[key]
        ]
        assert len(set(names)) == len(names)
    visuals = list((tmp_path / "Enterprise.Report/definition/pages").rglob("visual.json"))
    assert len(visuals) == 8
    for visual in visuals:
        state = json.loads(visual.read_text(encoding="utf-8"))["visual"]["query"]["queryState"]
        for role in state.values():
            for projection in role["projections"]:
                kind, field = next(iter(projection["field"].items()))
                table = field["Expression"]["SourceRef"]["Entity"]
                assert field["Property"] in (TABLES if kind == "Column" else MEASURES)[table]
