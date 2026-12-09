"""Guards of the table writer that need no Spark: where it may stage, what it may delete, when a run must not start."""
import pytest

from seismic import sinks


def writer(output="/spike/phase2/out", staging="/spike/phase2/staging"):
    return sinks.TableWriter(spark=None, output_root=output, staging_root=staging, run_id="r1")


@pytest.mark.parametrize("output, staging", [
    ("/seismic", "/seismic/_staging"),        # inside the tables: the scorer would read half-written files
    ("/seismic", "/seismic"),
    ("/spike/phase2/out", "/seismic/staging"),
    ("/spike/phase2/out", "/spike/phase2"),   # tables inside the staging root: a delete could reach them
])
def test_staging_must_lie_outside_the_tables_and_seismic(output, staging):
    with pytest.raises(ValueError):
        writer(output, staging)


@pytest.mark.parametrize("path", ["/seismic/live/triggers_avro", "/spike/phase2/out/live", "/spike/phase2/staging",
                                  "/spike/phase2/staging/", "/spike/phase2/stagingX/r1"])
def test_only_own_staging_directories_can_be_deleted(path):
    with pytest.raises(RuntimeError, match="refusing to delete"):
        writer()._remove_staging(path)  # refused before the file system is touched (spark is None)


def test_run_without_checkpoint_refuses_files_of_its_own_run_id():
    w = writer()
    w._files = lambda directory: [f"{directory}/dt=x/part-r1-b000000.avro", f"{directory}/dt=x/part-r10-b000000.avro"]
    with pytest.raises(RuntimeError, match="new run id"):
        w.refuse_if_published(["/spike/phase2/out/live/triggers_avro"])
    w._files = lambda directory: [f"{directory}/dt=x/part-r10-b000000.avro", f"{directory}/dt=x/part-r2-b000000.avro"]
    w.refuse_if_published(["/spike/phase2/out/live/triggers_avro"])
