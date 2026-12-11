"""The only code that deletes sink output (sink_cleanup), run against a small stand-in for the Hadoop file system."""
from types import SimpleNamespace
from urllib.parse import urlsplit

import pytest

from seismic import sink_cleanup

SINK = "/spike/phase1/live/chunk_index_runs_avro/run_id=r1"
CHECKPOINT = "/spike/phase1/checkpoints/chunk_index/r1"
COMMITTED = "rule_version=v1/dt=2019-07-06/part-00000-committed.avro"
ORPHAN = "rule_version=v1/dt=2019-07-06/part-00000-orphan.avro"


def log(*names, sink=SINK):
    entries = [f'{{"path":"hdfs://namenode:8020{sink}/{name}","size":10,"action":"add"}}' for name in names]
    return "\n".join(["v1", *entries])


class Path:
    def __init__(self, text):
        self.text = text

    def getName(self):
        return self.text.rsplit("/", 1)[-1]

    def toUri(self):
        return SimpleNamespace(getPath=lambda: urlsplit(self.text).path)

    def getFileSystem(self, conf):
        return conf


class Status:
    def __init__(self, path, size):
        self.path, self.size = path, size

    def getPath(self):
        return Path(self.path)

    def getLen(self):
        return self.size


class FileSystem:
    def __init__(self, files):
        self.files, self.deleted = dict(files), []

    def _below(self, directory):
        return [name for name in self.files if name.startswith(directory.text + "/")]

    def exists(self, path):
        return path.text in self.files or bool(self._below(path))

    def listStatus(self, directory):
        return [Status(name, len(self.files[name])) for name in self._below(directory)]

    def listFiles(self, directory, recursive):
        statuses = self.listStatus(directory)
        return SimpleNamespace(hasNext=lambda: bool(statuses), next=lambda: statuses.pop(0))

    def open(self, path):
        return self.files[path.text]

    def makeQualified(self, path):
        return path

    def delete(self, path, recursive):
        assert not recursive
        self.deleted.append(path.text)
        del self.files[path.text]


def sink(commit_log, sink_dir=SINK, names=(COMMITTED, ORPHAN)):
    """A resumed sink: checkpoint, data files and (unless commit_log is None) a commit log."""
    files = {f"{CHECKPOINT}/offsets/0": "x", **{f"{sink_dir}/{name}": "0123456789" for name in names}}
    if commit_log is not None:
        files[f"{sink_dir}/_spark_metadata/0"] = commit_log
    return FileSystem(files)


def reconcile(fs, sink_dir=SINK, **kwargs):
    jvm = SimpleNamespace(org=SimpleNamespace(apache=SimpleNamespace(
        hadoop=SimpleNamespace(fs=SimpleNamespace(Path=Path)),
        commons=SimpleNamespace(io=SimpleNamespace(IOUtils=SimpleNamespace(toString=lambda text, charset: text))))))
    spark = SimpleNamespace(_jvm=jvm, _jsc=SimpleNamespace(hadoopConfiguration=lambda: fs))
    return sink_cleanup.reconcile_sink(spark, sink_dir, CHECKPOINT, **kwargs)


def test_committed_files_are_never_deleted():
    # an empty batch ("v1" only), a normal one and a compacted log that repeats it
    fs = sink(log(COMMITTED))
    fs.files[f"{SINK}/_spark_metadata/1"] = "v1"
    fs.files[f"{SINK}/_spark_metadata/9.compact"] = log(COMMITTED)
    result = reconcile(fs, delete=True)
    assert result["committed_files"] == 1
    assert fs.deleted == [f"{SINK}/{ORPHAN}"]
    assert f"{SINK}/{COMMITTED}" in fs.files


def test_orphan_is_deleted_only_with_the_flag():
    fs = sink(log(COMMITTED))
    assert reconcile(fs)["orphans_deleted"] == 0 and fs.deleted == []
    result = reconcile(fs, delete=True)
    assert (result["orphans_found"], result["orphan_bytes"], result["orphans_deleted"]) == (1, 10, 1)
    assert fs.deleted == [f"{SINK}/{ORPHAN}"]


@pytest.mark.parametrize("commit_log", [
    None,                                                     # data files but no log directory
    "",                                                       # truncated to nothing
    "v2\n{}",                                                 # unknown format
    log(COMMITTED) + '\n{"path":"hdfs://nam',                 # truncated entry
    'v1\n{"size":10,"action":"add"}',                         # entry without a path
    'v1\n{"path":"x","action":"delete"}',                     # entries, but none names a committed file
    log("rule_version=v1/dt=2019-07-06/part-gone.avro"),      # log that does not fit the directory
])
def test_unreadable_log_is_refused(commit_log):
    for delete in (False, True):
        fs = sink(commit_log)
        with pytest.raises(RuntimeError, match="refusing to delete"):
            reconcile(fs, delete=delete)
        assert fs.deleted == []


def test_dry_run_deletes_nothing(capsys):
    fs = sink(log(COMMITTED))
    before = dict(fs.files)
    result = reconcile(fs)  # the default
    assert (result["resumed"], result["orphans_found"], result["orphans_deleted"]) == (True, 1, 0)
    assert fs.files == before and fs.deleted == []
    assert f"listed only (--reconcile-delete removes it): uncommitted file {SINK}/{ORPHAN}" in capsys.readouterr().out


@pytest.mark.parametrize("sink_dir", [
    "/seismic",
    "/seismic/live/triggers_avro",
    "hdfs://namenode:8020/seismic/live/triggers_avro",
    "/spike/../seismic/live/triggers_avro",
    "//seismic/live/triggers_avro",
])
def test_delete_below_seismic_is_refused(sink_dir):
    fs = sink(log(COMMITTED, sink=sink_dir), sink_dir=sink_dir)
    with pytest.raises(RuntimeError, match="refusing to delete below /seismic"):
        reconcile(fs, sink_dir=sink_dir, delete=True)
    with pytest.raises(RuntimeError, match="refusing to delete below /seismic"):
        sink_cleanup.plan("/", [("/seismic/live/x.avro", 1)], {}, delete=True)  # reached from a parent directory
    assert fs.deleted == []
    assert not sink_cleanup.is_protected("/seismic_compact/live") and not sink_cleanup.is_protected("/spike/seismic")
