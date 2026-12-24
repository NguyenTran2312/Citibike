"""Pure checkpoint-transition assertions for genuine post-commit recovery tests."""
import json


def _json(text, description):
    try:
        return json.loads(text)
    except (ValueError, TypeError) as error:
        raise AssertionError("invalid " + description) from error


def query_id(checkpoint):
    metadata = _json(checkpoint.get("metadata"), "checkpoint identity")
    assert isinstance(metadata, dict) and isinstance(metadata.get("id"), str) and metadata["id"], "missing query identity"
    return metadata["id"]


def _entry(checkpoint, kind, batch):
    assert batch in checkpoint.get(kind, []), f"missing {kind} entry for crashed batch {batch}"
    text = checkpoint.get(kind + "_entries", {}).get(str(batch))
    assert isinstance(text, str), f"missing {kind} file for crashed batch {batch}"
    lines = text.splitlines()
    assert len(lines) >= 2 and lines[0] == "v1", f"invalid {kind} marker format"
    return [_json(line, kind + " entry") for line in lines[1:]]


def pending_boundary(checkpoint):
    assert isinstance(checkpoint.get("path"), str) and checkpoint["path"], "missing checkpoint path"
    pending = set(checkpoint.get("offsets", [])) - set(checkpoint.get("commits", []))
    assert len(pending) == 1, f"expected one exact pending crashed batch, got {sorted(pending)}"
    batch = pending.pop()
    assert isinstance(batch, int) and batch >= 0, "invalid pending batch ID"
    offset = _entry(checkpoint, "offsets", batch)
    assert len(offset) >= 2 and all(isinstance(v, dict) for v in offset), "missing source offset boundary"
    assert str(batch) not in checkpoint.get("commits_entries", {}), "crashed batch already has a commit marker"
    return {"path": checkpoint["path"], "query_id": query_id(checkpoint), "batch_id": batch,
            "source_boundary": offset[1:]}


def assert_replay_completed(before, after):
    boundary = pending_boundary(before)
    batch = boundary["batch_id"]
    assert after.get("path") == boundary["path"], "replay checkpoint path changed"
    assert query_id(after) == boundary["query_id"], "replay checkpoint query identity changed"
    offset = _entry(after, "offsets", batch)
    assert offset[1:] == boundary["source_boundary"], "replay source boundary changed"
    commit = _entry(after, "commits", batch)
    assert len(commit) == 1 and isinstance(commit[0], dict), "invalid checkpoint commit marker"
    watermark = commit[0].get("nextBatchWatermarkMs")
    assert isinstance(watermark, int) and watermark >= 0, "invalid checkpoint commit watermark"
    assert batch not in set(after["offsets"]) - set(after["commits"]), "crashed batch remains pending"
    return {**boundary, "commit_marker_present": True, "pending_after": False, "status": "PASS"}
