"""Check an exported project's native files against Microsoft's published Fabric JSON schemas."""

import argparse
import json
from functools import cache
from pathlib import Path
from urllib.parse import urlparse
from urllib.request import urlopen

from jsonschema import validators
from referencing import Registry, Resource
from referencing.jsonschema import DRAFT7


@cache
def schema_at(uri):
    parsed = urlparse(uri)
    if parsed.scheme != "https" or parsed.netloc != "developer.microsoft.com":
        raise ValueError("unexpected schema host")
    with urlopen(uri, timeout=30) as response:
        return json.load(response)


def validate(project):
    paths = sorted(
        p
        for p in Path(project).rglob("*")
        if p.suffix.lower() in {".pbip", ".pbism", ".pbir", ".json"} and ".pbi" not in p.parts
    )
    registry = Registry(
        retrieve=lambda uri: Resource.from_contents(schema_at(uri), default_specification=DRAFT7)
    )
    count = 0
    for path in paths:
        data = json.loads(path.read_text(encoding="utf-8-sig"))
        uri = data.get("$schema")
        if not uri:
            continue
        schema = schema_at(uri)
        resource = Resource.from_contents(schema, default_specification=DRAFT7)
        validator = validators.validator_for(schema)(
            schema,
            registry=registry.with_resource(uri, resource),
            _resolver=registry.resolver(base_uri=uri),
        )
        try:
            validator.validate(data)
        except Exception as exc:
            raise ValueError(f"invalid Power BI file {path}: {exc}") from exc
        count += 1
    if not count:
        raise ValueError("no native project definitions found")
    print(f"{count} native Power BI definition files passed Microsoft schema validation")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("project", type=Path)
    validate(cli.parse_args().project)
