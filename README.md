# Seismic Pulse

A Kappa pipeline for earthquake detection, forecasting and early magnitude estimation, built for the
High Performance Data Processing term project. Two weeks of 2019 Ridgecrest seismometer data are replayed through
Kafka; results are written to HDFS and queried through Hive.

Status: repository bootstrap and cluster configuration (Phase 0). Processing code is added in later phases.

## Prerequisites

- Windows 11 with Docker Desktop (WSL2 backend), Git, Git Bash, Python 3.12 (`py -3.12`)
- 16 GB RAM recommended. The cluster limits add up to 4992 MB; cap the WSL VM in `%USERPROFILE%\.wslconfig`
  (for example `memory=8GB`) and restart WSL and Docker Desktop after changing it.
- Free disk space on the drive that holds Docker's data and this folder.

## Course package

`course-assets-v1/` is the fixed course input and is not tracked here. Restore it from the course zip:

1. Extract `course-assets-v1.zip` into the project root, so that `course-assets-v1/README.md` exists.
2. Verify it (Git Bash): `cd course-assets-v1 && sha256sum -c --quiet SHA256SUMS`. No output and exit code 0 means
   all 8020 files match.

Never edit files inside `course-assets-v1/`; the course scorer and producers read them as shipped.

## Python environment

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python -m pip install -r requirements.txt
```

ObsPy-dependent code runs in Linux containers; Windows Smart App Control blocks its native extension.
The scorer, `fastavro` and `pyarrow` work in the Windows environment. To run the helper tests in a Linux container:

```powershell
docker run --rm -e PYTHONDONTWRITEBYTECODE=1 -e PIP_CACHE_DIR=/cache/pip `
  -v "${PWD}:/work:ro" -v "${PWD}/out:/out" -v "${PWD}/cache/pip-linux:/cache/pip" `
  python@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016 `
  sh -c 'python -m venv /tmp/venv && /tmp/venv/bin/pip install -r /work/requirements.txt && cd /work && /tmp/venv/bin/python -m pytest -q -p no:cacheprovider course-assets-v1/seismohelpers/python/tests'
```

(`out/` and `cache/pip-linux/` must exist; both are ignored by git.)

## Running the cluster

Kafka 4.1 (KRaft), HDFS 3.4, Hive 4.0.1 from `course-assets-v1/docker/docker-compose.yml`, extended by
`docker/compose.override.yml`: named volumes for all state, healthchecks with ordered start, memory limits, a NameNode
format guard. Always use the wrapper, which sets the project name `seismic` and loads both files:

```powershell
.\scripts\compose.ps1 config -q      # validate
.\scripts\compose.ps1 up -d --wait   # start and wait until healthy
.\scripts\compose.ps1 ps
.\scripts\compose.ps1 stop           # halt, keep containers and data
```

A start waits until every service reports healthy (about one minute on a warm machine). All state lives in four named
volumes (`seismic_kafka-data`, `seismic_namenode-data`, `seismic_datanode-data`, `seismic_metastore-db`), so `stop`
followed by `start` keeps Kafka topics, HDFS files and Hive tables.

Apply the course contract to Hive once, after the first start (the DDL is not idempotent):

```powershell
docker exec seismic-hiveserver2-1 beeline -u jdbc:hive2://localhost:10000 -n hive -f /contract/contract.hql
```

Never use `down -v`, `docker volume rm` or `prune` on these volumes unless you want to lose all cluster data.
`down` removes the containers but keeps the volumes, and the wrapper refuses it without `-Force`.

Deliberate reset (loses all Kafka topics, HDFS data and Hive tables; the contract must be applied again):

```powershell
.\scripts\compose.ps1 down -Force -v
.\scripts\compose.ps1 up -d --wait
```

Host ports: Kafka 9092, HDFS UI 9870 and RPC 8020, HiveServer2 10000
(UI 10002); override with `KAFKA_PORT`, `HDFS_UI_PORT`, `HDFS_RPC_PORT`, `HIVE_PORT`, `HIVE_UI_PORT`.

The HDFS DataNode port is not published, so engines that write to HDFS must run inside the compose network.

## Layout

| Path | Content |
|---|---|
| `docker/` | compose override for the course cluster |
| `scripts/` | cluster wrapper |
| `requirements.txt` | pinned Python packages |
| `course-assets-v1/` | fixed course package (not tracked) |

## Data and citations

Waveforms, picks, catalog and station metadata: Southern California Earthquake Data Center (SCEDC),
doi:10.7909/C3WD3xH1; network CI, doi:10.7914/SN/CI; served from the AWS Open Data bucket `s3://scedc-pds`.
Faults: California Geological Survey, Fault Activity Map of California. The catalog publication delays and
revisions are simulated by the course package.

All times are UTC.
