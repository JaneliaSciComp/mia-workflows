import hashlib
import json

import pytest
import yaml

from mia_data.gallery import crop_evidence, gallery_files


def _tree(tmp_path, ids=("c1", "c2")):
    cw, vw = tmp_path / "crop-ws", tmp_path / "verify-ws"
    verified = []
    for c in ids:
        (cw / "crops" / c).mkdir(parents=True), (vw / "preview" / c).mkdir(parents=True)
        (cw / "crops" / c / "raw.png").write_bytes(b"raw" + c.encode())
        (cw / "crops" / c / "junk.txt").write_text("never published")
        (vw / "preview" / c / "overlay.png").write_bytes(b"ov" + c.encode())
        said = json.dumps({"crop_id": c, "workspace": str(cw)}).encode()
        (cw / "crops" / c / "crop.json").write_bytes(said)
        digests = {
            "raw.png": hashlib.sha256(b"raw" + c.encode()).hexdigest(),
            "crop.json": hashlib.sha256(said).hexdigest(),
        }
        verified.append({"crop_id": c, "files": digests})
    (vw / "binding.yaml").write_text("record: x\n")
    (vw / "verify.json").write_text("{}")
    return cw, vw, verified


def test_gallery_files_only_verified(tmp_path):
    cw, vw, verified = _tree(tmp_path, ("c1", "c2", "c3"))
    files = gallery_files(cw, vw, verified[:2])
    assert sorted(files) == [
        "binding.yaml",
        "c1/overlay.png",
        "c1/raw.png",
        "c2/overlay.png",
        "c2/raw.png",
        "verify.json",
    ]
    (cw / "crops" / "c1" / "raw.png").write_bytes(b"swapped")
    with pytest.raises(ValueError):
        gallery_files(cw, vw, verified[:1])


def test_gallery_files_refuse_symlinks(tmp_path):
    cw, vw, verified = _tree(tmp_path, ("c1",))
    (vw / "preview").rename(tmp_path / "elsewhere")
    (vw / "preview").symlink_to(tmp_path / "elsewhere")  # a job pointing its output outside its workspace
    with pytest.raises(ValueError, match="overlay.png"):
        gallery_files(cw, vw, verified)


def test_crop_evidence_holds_each_crops_record_and_no_word_of_the_installation(tmp_path):
    cw, vw, verified = _tree(tmp_path)
    private = [str(tmp_path), str(cw), "node7.example.org", "i7-e11", "svc"]
    (vw / "binding.yaml").write_text(f"record: x\nraw: [{{urls: ['{tmp_path}/raw/x.tif']}}]\nreasons: [guessed]\n")
    (vw / "verify.json").write_text(json.dumps({"round": "i7-e11", "host": "node7.example.org", "kind": "svc-like"}))
    record = tmp_path / "record.yaml"
    record.write_text(f"id: x\nfiles: ['{tmp_path}/downloads/x.tif']\n")
    text, items = crop_evidence(cw, vw, verified, record, private)
    assert text == "# The crops in this set\n\n- `c1`\n- `c2`\n"
    assert sorted(items) == [
        "binding.yaml",
        "c1/crop.json",
        "c1/overlay.png",
        "c1/raw.png",
        "c2/crop.json",
        "c2/overlay.png",
        "c2/raw.png",
        "record.yaml",
        "verify.json",
    ]
    texts = {rel: item for rel, item in items.items() if not rel.endswith(".png")}
    for rel, item in texts.items():
        assert isinstance(item, bytes), rel
        for word in private[:4]:
            assert word.encode() not in item, (rel, word)
    assert items["c1/raw.png"] == b"rawc1" and items["c2/overlay.png"] == b"ovc2"  # a picture is as the job wrote it
    assert json.loads(items["c1/crop.json"]) == {"crop_id": "c1", "workspace": "(installation)"}  # longest word first
    assert yaml.safe_load(items["record.yaml"])["files"] == ["(installation)/downloads/x.tif"]
    binding = yaml.safe_load(items["binding.yaml"])
    assert "reasons" not in binding and binding["raw"] == [{"urls": ["(installation)/raw/x.tif"]}]
    assert json.loads(items["verify.json"])["kind"] == "svc-like"  # a name of three letters is in too many words
    record.unlink()
    with pytest.raises(ValueError, match="record"):
        crop_evidence(cw, vw, verified, record, private)
