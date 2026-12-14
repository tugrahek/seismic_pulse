"""Idempotent table writer for foreachBatch output (used instead of Spark's file sink for the contract tables).

A batch is written to a staging directory outside the tables and each file is then renamed (atomic on HDFS) to
<table>/<partitions>/part-<tag>.<avro|parquet>, where the tag holds the run id and the batch id. A batch that is
processed again after a crash produces the same rows under the same names: an existing file is kept after checking that
it holds those rows (wall-clock column apart). Nothing under a table directory is ever deleted or overwritten. The only
deletions are the writer's own staging directories, and each one is logged."""
import uuid

# columns that legitimately differ when a batch is processed again
WALL_CLOCK_COLUMNS = ("emitted_wall_ms", "emitted_wall_ts")


def _under(path: str, root: str) -> bool:
    root = root.rstrip("/")
    return path.rstrip("/") == root or path.startswith(root + "/")


class TableWriter:
    def __init__(self, spark, output_root: str, staging_root: str, run_id: str, fail_after_publishes: int = 0):
        if _under(staging_root, output_root) or _under(output_root, staging_root) or _under(staging_root, "/seismic"):
            raise ValueError(f"staging root {staging_root} must lie outside the tables ({output_root}) and outside /seismic")
        self.spark = spark
        self.output_root = output_root.rstrip("/")
        self.staging_root = staging_root.rstrip("/")
        self.run_id = run_id
        self.fail_after_publishes = fail_after_publishes  # test only: raise after this many renames
        self.published = 0

    def _fs(self, path: str):
        jvm_path = self.spark._jvm.org.apache.hadoop.fs.Path(path)
        return jvm_path.getFileSystem(self.spark._jsc.hadoopConfiguration()), jvm_path

    def _path(self, path: str):
        return self.spark._jvm.org.apache.hadoop.fs.Path(path)

    def _files(self, directory: str) -> list:
        """Data files below a directory (paths without scheme), skipping markers such as _SUCCESS."""
        fs, root = self._fs(directory)
        out = []
        if fs.exists(root):
            it = fs.listFiles(root, True)
            while it.hasNext():
                path = it.next().getPath()
                if not path.getName().startswith(("_", ".")):
                    out.append(path.toUri().getPath())
        return sorted(out)

    def refuse_if_published(self, directories: list):
        """A run without a checkpoint must not find files of its run id: its batch numbers start again at 0, so the new
        data would be taken for already published."""
        mine = [f for d in directories for f in self._files(d) if f.rsplit("/", 1)[1].startswith(f"part-{self.run_id}-")]
        if mine:
            raise RuntimeError(f"run id {self.run_id} already has {len(mine)} files (for example {mine[0]}) but no "
                               f"checkpoint: use a new run id")

    def publish(self, df, table_dir: str, partitions: list, tag: str, fmt: str, avro_schema: str = None) -> int:
        """Write df (not empty) to table_dir; returns the number of files renamed into the table."""
        staging = f"{self.staging_root}/{self.run_id}/{table_dir.strip('/').rsplit('/', 1)[1]}/{tag}"
        attempt = f"{staging}/{uuid.uuid4().hex[:12]}"
        writer = df.coalesce(1).write.format(fmt)
        if partitions:
            writer = writer.partitionBy(*partitions)
        if avro_schema:
            writer = writer.option("avroSchema", avro_schema)
        writer.save(attempt)
        extension = "avro" if fmt == "avro" else "parquet"
        renamed = 0
        for source in self._files(attempt):
            relative = source.rsplit("/", 1)[0][len(attempt):].strip("/")
            directory = f"{table_dir}/{relative}" if relative else table_dir
            target = f"{directory}/part-{tag}.{extension}"
            fs, target_path = self._fs(target)
            if fs.exists(target_path):
                self._check_same(source, target, fmt)
                print(f"SINK kept existing {target}", flush=True)
                continue
            fs.mkdirs(self._path(directory))
            if not fs.rename(self._path(source), target_path):
                raise RuntimeError(f"rename {source} -> {target} failed")
            renamed += 1
            self.published += 1
            if self.fail_after_publishes and self.published == self.fail_after_publishes:
                raise RuntimeError(f"INJECTED FAILURE after {self.published} published files (last: {target})")
        self._remove_staging(staging)
        return renamed

    @staticmethod
    def _comparable(df, columns: list):
        """df restricted to columns, in a form that exceptAll accepts. Spark refuses set operations on a MAP column, so a
        top-level MAP column (predictions_avro.features, the only one in the contract tables) is replaced by its entries
        sorted by key: same values, whatever the order the map was written in. Without a MAP column this is df.select(columns)."""
        from pyspark.sql import functions as F
        from pyspark.sql import types as T
        maps = [c for c in columns if isinstance(df.schema[c].dataType, T.MapType)]
        if not maps:
            return df.select(columns)
        return df.select([F.array_sort(F.map_entries(F.col(c))).alias(c) if c in maps else F.col(c) for c in columns])

    def _check_same(self, source: str, target: str, fmt: str):
        new = self.spark.read.format(fmt).load(source)
        old = self.spark.read.format(fmt).load(target)
        columns = [c for c in new.columns if c not in WALL_CLOCK_COLUMNS]
        missing = self._comparable(new, columns).exceptAll(self._comparable(old, columns)).count()
        extra = self._comparable(old, columns).exceptAll(self._comparable(new, columns)).count()
        if missing or extra:
            raise RuntimeError(f"{target} exists with other rows ({missing} missing, {extra} extra): the replayed batch "
                               f"is not the same; nothing was changed")

    def _remove_staging(self, staging: str):
        if not _under(staging, self.staging_root) or staging.rstrip("/") == self.staging_root:
            raise RuntimeError(f"refusing to delete {staging}: not a staging directory of this writer")
        fs, path = self._fs(staging)
        if fs.exists(path):
            fs.delete(path, True)
            print(f"SINK deleted own staging {staging}", flush=True)
