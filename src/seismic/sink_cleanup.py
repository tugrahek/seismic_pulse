"""Cleanup of a Spark file-sink directory on resume (Phase 1 jobs; contract tables use sinks.TableWriter instead).

A micro-batch that was planned but not committed when the process died leaves data files that the sink's commit log
(_spark_metadata) does not list. By default they are only listed. They are deleted only on request, never below
/seismic, and never when the log cannot be fully read or does not fit the directory. plan() holds these rules and is
plain Python; reconcile_sink() does the file system work."""
import json
import posixpath
from urllib.parse import urlsplit

PROTECTED_ROOT = "/seismic"


def uri_path(path: str) -> str:
    """The path of a file URI, without scheme and authority."""
    return path if path.startswith("/") else urlsplit(path).path


def is_protected(path: str) -> bool:
    clean = posixpath.normpath("/" + uri_path(path).lstrip("/"))
    return clean == PROTECTED_ROOT or clean.startswith(PROTECTED_ROOT + "/")


def committed_paths(logs: dict, to_path=uri_path) -> set:
    """Files listed by the commit log ({file name: text}). Raises if any part of the log is not understood."""
    committed, records = set(), 0
    for name, text in sorted(logs.items()):
        lines = [line.strip() for line in text.splitlines() if line.strip()]
        if not lines or lines[0] != "v1":
            raise RuntimeError(f"commit log {name} does not start with 'v1'; refusing to delete anything")
        for line in lines[1:]:
            try:
                record = json.loads(line)
                path, action = record["path"], record.get("action", "add")
            except (ValueError, KeyError, TypeError) as error:
                raise RuntimeError(f"commit log {name} has an unreadable entry; refusing to delete anything") from error
            records += 1
            if action == "add":
                committed.add(to_path(path))
    if records and not committed:
        raise RuntimeError("the commit log has entries but names no committed file; refusing to delete anything")
    return committed


def plan(root: str, files: list, logs: dict, delete: bool, to_path=uri_path) -> dict:
    """Decides what is uncommitted and what may be deleted; touches nothing.

    files: (path, size) of every file below root. logs: the commit log, or None if there is no log directory."""
    if delete and (is_protected(root) or any(is_protected(path) for path, _ in files)):
        raise RuntimeError(f"refusing to delete below {PROTECTED_ROOT} (sink directory {root})")
    data = [(path, size) for path, size in files
            if "/_spark_metadata/" not in path and not path.rsplit("/", 1)[-1].startswith(("_", "."))]
    if logs is None:
        if data:
            raise RuntimeError(f"{root} holds data files but no commit log; refusing to delete anything")
        logs = {}
    committed = committed_paths(logs, to_path)
    absent = committed - {path for path, _ in data}
    if absent:
        raise RuntimeError(f"{len(absent)} committed files are not in {root} (for example {min(absent)}): the log does "
                           f"not fit the directory; refusing to delete anything")
    orphans = sorted((path, size) for path, size in data if path not in committed)
    return {"committed_files": len(committed), "orphans": orphans, "delete": orphans if delete else []}


def reconcile_sink(spark, path: str, checkpoint: str, delete: bool = False) -> dict:
    """On resume (the checkpoint exists), report the data files of the sink directory that its commit log does not list,
    and delete them if asked to. Spark writes the unfinished batch again under new names, so until they are deleted every
    reader that lists the directory (Hive, the course scorer) sees those rows twice."""
    if delete and is_protected(path):
        raise RuntimeError(f"refusing to delete below {PROTECTED_ROOT} (sink directory {path})")
    jvm, hconf = spark._jvm, spark._jsc.hadoopConfiguration()
    new_path = jvm.org.apache.hadoop.fs.Path
    ckpt, root = new_path(checkpoint), new_path(path)
    fs = root.getFileSystem(hconf)
    result = {"resumed": False, "committed_files": 0, "orphans_found": 0, "orphan_bytes": 0, "orphans_deleted": 0}
    if not fs.exists(ckpt):
        return result
    result["resumed"] = True
    if not fs.exists(root):
        return result
    meta = new_path(path + "/_spark_metadata")
    logs = None
    if fs.exists(meta):
        # Read the commit log with the Hadoop API: Spark's own readers treat a path below '_spark_metadata' as hidden
        # and return nothing, which would make every committed file look like an orphan.
        logs = {}
        for status in fs.listStatus(meta):
            log_file = status.getPath()
            if not log_file.getName().startswith("."):
                logs[log_file.getName()] = jvm.org.apache.commons.io.IOUtils.toString(fs.open(log_file), "UTF-8")
    found = {}
    listing = fs.listFiles(root, True)
    while listing.hasNext():
        status = listing.next()
        found[status.getPath().toUri().getPath()] = (status.getPath(), status.getLen())
    todo = plan(fs.makeQualified(root).toUri().getPath(), [(name, size) for name, (_, size) in found.items()], logs,
                delete, lambda text: new_path(text).toUri().getPath())
    result["committed_files"] = todo["committed_files"]
    for name, size in todo["orphans"]:
        verb = "deleting" if delete else "listed only (--reconcile-delete removes it):"
        print(f"RECONCILE {verb} uncommitted file {name} ({size} bytes)", flush=True)
        result["orphans_found"] += 1
        result["orphan_bytes"] += size
    for name, _ in todo["delete"]:
        fs.delete(found[name][0], False)
        result["orphans_deleted"] += 1
    return result
