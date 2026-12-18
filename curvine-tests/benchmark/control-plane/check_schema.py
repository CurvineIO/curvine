#!/usr/bin/env python3
"""Compare the protobuf descriptors compiled from two Curvine checkouts."""
import argparse
from pathlib import Path
import subprocess
import tempfile

from google.protobuf import descriptor_pb2


def descriptors(root):
    files = {}
    for folder in ("crates/common/curvine-proto/proto", "crates/metadata/curvine-raft/proto"):
        directory = root / folder
        with tempfile.TemporaryDirectory() as temp:
            output = Path(temp) / "schema.pb"
            subprocess.run(["protoc", "-I.", f"--descriptor_set_out={output}",
                            *sorted(path.name for path in directory.glob("*.proto"))], cwd=directory, check=True)
            result = descriptor_pb2.FileDescriptorSet.FromString(output.read_bytes())
        for file in result.file:
            files[file.name] = file
    return files


def compare(before, after):
    added, checked = [], []
    for name, old in before.items():
        new = after[name]
        assert (new.package, new.syntax) == (old.package, old.syntax), name
        by_name = {message.name: message for message in new.message_type}
        for message in old.message_type:
            candidate = type(message)()
            candidate.CopyFrom(by_name[message.name])
            old_tags = {field.number for field in message.field}
            for index in reversed(range(len(candidate.field))):
                field = candidate.field[index]
                if field.number in old_tags:
                    continue
                assert field.label != field.LABEL_REQUIRED, (name, message.name, field.name)
                assert all(not r.start <= field.number < r.end for r in message.reserved_range)
                assert field.name not in message.reserved_name
                added.append(f"{old.package}.{message.name}.{field.name} = {field.number}")
                del candidate.field[index]
            assert candidate == message, f"existing field, enum, oneof, options or reservations changed in {name}/{message.name}"
            checked.append(message.name)
        for attr in ("enum_type", "service", "extension"):
            current = {item.name: item for item in getattr(new, attr)}
            for item in getattr(old, attr):
                assert current[item.name] == item, (name, item.name)
    print(f"{len(checked)} existing message descriptors matched. Added fields:")
    print("\n".join(sorted(added)))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("before", type=Path)
    parser.add_argument("after", type=Path)
    args = parser.parse_args()
    compare(descriptors(args.before.resolve()), descriptors(args.after.resolve()))
