import threading

import pytest

from deltaflow.storage import LocalStorageProvider, StorageProvider


def test_protocol(tmp_path):
    assert isinstance(LocalStorageProvider(tmp_path), StorageProvider)


def test_write_new_never_overwrites(tmp_path):
    s = LocalStorageProvider(tmp_path)
    s.write_new("data/t/a.bin", b"1")
    with pytest.raises(FileExistsError):
        s.write_new("data/t/a.bin", b"2")
    assert s.read_bytes("data/t/a.bin") == b"1"


def test_put_if_absent(tmp_path):
    s = LocalStorageProvider(tmp_path)
    assert s.put_if_absent("manifests/snap-1.json", b"a") is True
    assert s.put_if_absent("manifests/snap-1.json", b"b") is False
    assert s.read_bytes("manifests/snap-1.json") == b"a"
    # no temp files left behind
    assert [f.path for f in s.list()] == ["manifests/snap-1.json"]
    assert not [p for p in (tmp_path / "manifests").iterdir() if p.name.startswith(".")]


def test_put_if_absent_concurrent_single_winner(tmp_path):
    s = LocalStorageProvider(tmp_path)
    results = {}
    barrier = threading.Barrier(16)

    def worker(i):
        barrier.wait()
        results[i] = s.put_if_absent("commits/commit-7.json", f"w{i}".encode())

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(16)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    winners = [i for i, ok in results.items() if ok]
    assert len(winners) == 1
    assert s.read_bytes("commits/commit-7.json") == f"w{winners[0]}".encode()


@pytest.mark.parametrize("bad", ["", ".", "/etc/passwd", "../x", "a/../../x"])
def test_path_escape_rejected(tmp_path, bad):
    s = LocalStorageProvider(tmp_path / "root")
    with pytest.raises(ValueError):
        s.write_new(bad, b"x")


def test_symlink_escape_rejected(tmp_path):
    root = tmp_path / "root"
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "secret.bin").write_bytes(b"s")
    s = LocalStorageProvider(root)
    (root / "dirlink").symlink_to(outside, target_is_directory=True)
    (root / "filelink.bin").symlink_to(outside / "secret.bin")
    (root / "dangling.bin").symlink_to(outside / "new.bin")
    for op in (lambda: s.write_new("dirlink/x.bin", b"x"),
               lambda: s.put_if_absent("dirlink/m.json", b"x"),
               lambda: s.read_bytes("dirlink/secret.bin"),
               lambda: s.read_bytes("filelink.bin"),
               lambda: s.write_new("dangling.bin", b"x"),
               lambda: s.delete("filelink.bin"),
               lambda: s.list("dirlink")):
        with pytest.raises(ValueError):
            op()
    assert not (outside / "x.bin").exists() and not (outside / "new.bin").exists()
    assert (outside / "secret.bin").exists()
    assert [f.path for f in s.list()] == []  # escaping symlinks are not listed


def test_internal_symlink_allowed(tmp_path):
    s = LocalStorageProvider(tmp_path)
    s.write_new("a/1.bin", b"abc")
    (tmp_path / "alias").symlink_to(tmp_path / "a", target_is_directory=True)
    assert s.read_bytes("alias/1.bin") == b"abc"


def test_list_delete_open(tmp_path):
    s = LocalStorageProvider(tmp_path)
    s.write_new("a/1.bin", b"abc")
    s.write_new("a/b/2.bin", b"de")
    s.write_new("c.bin", b"f")
    assert [f.path for f in s.list("a")] == ["a/1.bin", "a/b/2.bin"]
    assert [f.size for f in s.list("a")] == [3, 2]
    assert s.list("missing") == []
    with s.open_input("a/1.bin") as f:
        assert f.read() == b"abc"
    s.delete("a/1.bin")
    assert not s.exists("a/1.bin")
    assert s.local_path("c.bin").endswith("c.bin")
