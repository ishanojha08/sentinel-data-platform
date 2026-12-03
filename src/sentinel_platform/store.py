"""Durable SQLite control plane with transactional claims, leases and an event outbox.

SQLite limits are explicit: suitable for one shared-filesystem node, not distributed HA.
"""
from __future__ import annotations

import json
import sqlite3
import time
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

from sentinel_platform.spec import PipelineSpec

SCHEMA = """
CREATE TABLE IF NOT EXISTS pipelines (
  id TEXT PRIMARY KEY, team TEXT NOT NULL, name TEXT NOT NULL, version INTEGER NOT NULL,
  spec_json TEXT NOT NULL, spec_sha TEXT NOT NULL, created_at REAL NOT NULL,
  updated_at REAL NOT NULL, next_run_at REAL
);
CREATE INDEX IF NOT EXISTS idx_pipelines_team ON pipelines(team);
CREATE TABLE IF NOT EXISTS runs (
  id TEXT PRIMARY KEY, pipeline_id TEXT NOT NULL REFERENCES pipelines(id),
  team TEXT NOT NULL, spec_json TEXT NOT NULL, version INTEGER NOT NULL,
  idempotency_key TEXT NOT NULL, status TEXT NOT NULL, attempt INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER NOT NULL, due_at REAL NOT NULL, lease_until REAL,
  lease_owner TEXT, created_at REAL NOT NULL, started_at REAL, finished_at REAL,
  last_error TEXT, result_json TEXT, source_override TEXT,
  UNIQUE(pipeline_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_runs_claim ON runs(status,due_at,lease_until);
CREATE INDEX IF NOT EXISTS idx_runs_team ON runs(team,created_at);
CREATE TABLE IF NOT EXISTS attempts (
  id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT NOT NULL REFERENCES runs(id),
  number INTEGER NOT NULL, worker_id TEXT NOT NULL, started_at REAL NOT NULL,
  ended_at REAL, status TEXT NOT NULL, error TEXT,
  UNIQUE(run_id,number)
);
CREATE TABLE IF NOT EXISTS events (
  id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT NOT NULL REFERENCES runs(id),
  status TEXT NOT NULL, details_json TEXT NOT NULL, occurred_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_events_run ON events(run_id,id);
CREATE TABLE IF NOT EXISTS dataset_versions (
  id INTEGER PRIMARY KEY AUTOINCREMENT, team TEXT NOT NULL, dataset TEXT NOT NULL,
  run_id TEXT NOT NULL REFERENCES runs(id), output_path TEXT NOT NULL, committed_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_dataset_versions ON dataset_versions(team,dataset,id);
CREATE TABLE IF NOT EXISTS current_datasets (
  team TEXT NOT NULL, dataset TEXT NOT NULL, run_id TEXT NOT NULL REFERENCES runs(id),
  output_path TEXT NOT NULL, committed_at REAL NOT NULL,
  PRIMARY KEY(team,dataset)
);
CREATE TABLE IF NOT EXISTS lineage_outbox (
  id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT NOT NULL REFERENCES runs(id),
  event_json TEXT NOT NULL, delivered_at REAL, tries INTEGER NOT NULL DEFAULT 0,
  last_error TEXT
);
"""


def dumps(data: Any) -> str:
    return json.dumps(data, sort_keys=True, separators=(",", ":"), default=str)


def item(row: sqlite3.Row | None) -> dict | None:
    return dict(row) if row is not None else None


class Store:
    def __init__(self, path: Path, lease_seconds: int = 30, max_per_team: int = 2, namespace: str = "sentinel-local"):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.lease_seconds = lease_seconds
        self.max_per_team = max_per_team
        self.namespace = namespace
        with self.conn() as con:
            con.executescript(SCHEMA)
            # Minimal migration for users upgrading from the initial prototype.
            columns={r["name"] for r in con.execute("PRAGMA table_info(runs)")}
            if "source_override" not in columns:
                con.execute("ALTER TABLE runs ADD COLUMN source_override TEXT")

    @contextmanager
    def conn(self, write: bool = False) -> Iterator[sqlite3.Connection]:
        con = sqlite3.connect(str(self.path), timeout=30, isolation_level=None)
        con.row_factory = sqlite3.Row
        con.execute("PRAGMA foreign_keys = ON")
        con.execute("PRAGMA busy_timeout = 30000")
        con.execute("PRAGMA journal_mode = WAL")
        if write:
            con.execute("BEGIN IMMEDIATE")
        try:
            yield con
            if write:
                con.execute("COMMIT")
        except BaseException:
            if write and con.in_transaction:
                con.execute("ROLLBACK")
            raise
        finally:
            con.close()

    def register(self, spec: PipelineSpec, now: float | None = None) -> dict:
        now = now if now is not None else time.time()
        pipeline_id = f"{spec.team}.{spec.name}"
        raw = dumps(spec.model_dump(mode="json"))
        checksum = spec.sha256()
        with self.conn(write=True) as c:
            # A dataset has one producer per team; DAGs must be acyclic.
            other_specs=[]
            for row in c.execute("SELECT id,spec_json FROM pipelines WHERE team=? AND id!=?",(spec.team,pipeline_id)):
                old=PipelineSpec.model_validate_json(row["spec_json"])
                if old.output_dataset==spec.output_dataset:
                    raise ValueError(f"dataset already produced by {row['id']}")
                other_specs.append(old)
            edges=[(x.source_dataset,x.output_dataset) for x in other_specs]
            graph={}
            for src,dest in edges:
                graph.setdefault(src,[]).append(dest)
            frontier=[spec.output_dataset];visited=set()
            while frontier:
                current=frontier.pop()
                if current==spec.source_dataset:
                    raise ValueError("pipeline dependency cycle is not permitted")
                if current in visited:continue
                visited.add(current)
                frontier.extend(graph.get(current,[]))
            prior = c.execute("SELECT * FROM pipelines WHERE id=?", (pipeline_id,)).fetchone()
            if prior and prior["spec_sha"] == checksum:
                return item(prior)
            version = prior["version"] + 1 if prior else 1
            next_run = now + spec.schedule_interval_minutes * 60 if spec.schedule_interval_minutes else None
            if prior and PipelineSpec.model_validate_json(prior["spec_json"]).schedule_interval_minutes == spec.schedule_interval_minutes:
                next_run = prior["next_run_at"]
            if prior:
                c.execute("UPDATE pipelines SET version=?,spec_json=?,spec_sha=?,updated_at=?,next_run_at=? WHERE id=?",
                          (version, raw, checksum, now, next_run, pipeline_id))
            else:
                c.execute("INSERT INTO pipelines VALUES (?,?,?,?,?,?,?,?,?)",
                          (pipeline_id, spec.team, spec.name, version, raw, checksum, now, now, next_run))
            return item(c.execute("SELECT * FROM pipelines WHERE id=?", (pipeline_id,)).fetchone())

    def get_pipeline(self, pipeline_id: str, team: str) -> dict | None:
        with self.conn() as c:
            return item(c.execute("SELECT * FROM pipelines WHERE id=? AND team=?", (pipeline_id, team)).fetchone())

    def list_pipelines(self, team: str) -> list[dict]:
        with self.conn() as c:
            return [item(r) for r in c.execute("SELECT * FROM pipelines WHERE team=? ORDER BY id", (team,))]

    def _enqueue(self, c: sqlite3.Connection, pipeline: sqlite3.Row, key: str, now: float,
                 source_override: str | None = None) -> dict:
        prior = c.execute("SELECT * FROM runs WHERE pipeline_id=? AND idempotency_key=?", (pipeline["id"],key)).fetchone()
        if prior:
            return item(prior)
        spec = PipelineSpec.model_validate_json(pipeline["spec_json"])
        run_id = str(uuid.uuid4())
        c.execute("""INSERT INTO runs (id,pipeline_id,team,spec_json,version,idempotency_key,status,attempt,max_attempts,due_at,created_at,source_override)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
            (run_id,pipeline["id"],pipeline["team"],pipeline["spec_json"],pipeline["version"],key,"QUEUED",0,spec.max_attempts,now,now,source_override))
        self._event(c,run_id,"QUEUED",{"version":pipeline["version"],"key":key},now)
        return item(c.execute("SELECT * FROM runs WHERE id=?", (run_id,)).fetchone())

    def enqueue(self, pipeline_id: str, team: str, key: str, now: float | None = None) -> dict:
        if not key or len(key) > 128 or any(ord(x) < 32 for x in key):
            raise ValueError("idempotency key must be 1-128 printable characters")
        now = now if now is not None else time.time()
        with self.conn(write=True) as c:
            row = c.execute("SELECT * FROM pipelines WHERE id=? AND team=?", (pipeline_id,team)).fetchone()
            if not row:
                raise KeyError("pipeline not found")
            return self._enqueue(c,row,key,now)

    def schedule_due(self, now: float | None = None) -> list[dict]:
        now = now if now is not None else time.time()
        created = []
        with self.conn(write=True) as c:
            due = c.execute("SELECT * FROM pipelines WHERE next_run_at IS NOT NULL AND next_run_at<=?", (now,)).fetchall()
            for pipeline in due:
                spec = PipelineSpec.model_validate_json(pipeline["spec_json"])
                key = f"schedule:{int(pipeline['next_run_at'])}"
                created.append(self._enqueue(c,pipeline,key,now))
                # Skip overdue periods (no unbounded catchup storms).
                c.execute("UPDATE pipelines SET next_run_at=? WHERE id=?",
                          (now + spec.schedule_interval_minutes * 60,pipeline["id"]))
        return created

    def _event(self, c: sqlite3.Connection, run_id: str, status: str, detail: dict, now: float) -> None:
        c.execute("INSERT INTO events(run_id,status,details_json,occurred_at) VALUES (?,?,?,?)",
                  (run_id,status,dumps(detail),now))

    def _lineage(self, c: sqlite3.Connection, run: sqlite3.Row, state: str, now: float) -> None:
        from sentinel_platform.lineage import make_lineage_event
        spec = PipelineSpec.model_validate_json(run["spec_json"])
        payload = make_lineage_event(run["id"],spec,state,self.namespace,now)
        c.execute("INSERT INTO lineage_outbox(run_id,event_json) VALUES (?,?)", (run["id"],dumps(payload)))

    def claim(self, worker_id: str, now: float | None = None) -> dict | None:
        now = now if now is not None else time.time()
        with self.conn(write=True) as c:
            candidates = c.execute("""SELECT * FROM runs
                WHERE (status IN ('QUEUED','RETRY_WAIT') AND due_at<=?)
                   OR (status='RUNNING' AND lease_until<=?)
                ORDER BY created_at,id LIMIT 200""", (now,now)).fetchall()
            active = {r["team"]:r["n"] for r in c.execute("SELECT team,COUNT(*) n FROM runs WHERE status='RUNNING' AND lease_until>? GROUP BY team",(now,))}
            for run in candidates:
                if active.get(run["team"],0) >= self.max_per_team:
                    continue
                if run["status"] == "RUNNING":
                    c.execute("UPDATE attempts SET status='LOST_LEASE',ended_at=?,error='Worker lease expired' WHERE run_id=? AND number=? AND status='RUNNING'",
                              (now,run["id"],run["attempt"]))
                if run["attempt"] >= run["max_attempts"]:
                    c.execute("UPDATE runs SET status='FAILED',lease_owner=NULL,lease_until=NULL,finished_at=?,last_error=? WHERE id=?",
                              (now,"Worker lease expired; attempts exhausted",run["id"]))
                    self._event(c,run["id"],"FAILED",{"reason":"attempts exhausted after lease loss"},now)
                    self._lineage(c,run,"FAIL",now)
                    continue
                attempt = run["attempt"] + 1
                c.execute("""UPDATE runs SET status='RUNNING',attempt=?,lease_owner=?,lease_until=?,started_at=COALESCE(started_at,?) WHERE id=?""",
                          (attempt,worker_id,now+self.lease_seconds,now,run["id"]))
                c.execute("INSERT INTO attempts(run_id,number,worker_id,started_at,status) VALUES (?,?,?,?,?)",
                          (run["id"],attempt,worker_id,now,"RUNNING"))
                self._event(c,run["id"],"RUNNING",{"worker":worker_id,"attempt":attempt},now)
                self._lineage(c,run,"START",now)
                active[run["team"]] = active.get(run["team"],0)+1
                return item(c.execute("SELECT * FROM runs WHERE id=?", (run["id"],)).fetchone())
        return None

    def heartbeat(self, run_id: str, worker_id: str, now: float | None = None) -> bool:
        now = now if now is not None else time.time()
        with self.conn(write=True) as c:
            changed = c.execute("UPDATE runs SET lease_until=? WHERE id=? AND status='RUNNING' AND lease_owner=? AND lease_until>?",
                               (now+self.lease_seconds,run_id,worker_id,now)).rowcount
            return bool(changed)

    def finish(self, run_id: str, worker_id: str, status: str, result: dict | None = None,
               error: str | None = None, now: float | None = None) -> dict:
        if status not in ("SUCCEEDED","QUALITY_FAILED","ERROR"):
            raise ValueError("invalid worker outcome")
        now = now if now is not None else time.time()
        with self.conn(write=True) as c:
            run = c.execute("SELECT * FROM runs WHERE id=?", (run_id,)).fetchone()
            if not run or run["status"] != "RUNNING" or run["lease_owner"] != worker_id or run["lease_until"] <= now:
                raise ValueError("worker does not hold a live lease")
            spec = PipelineSpec.model_validate_json(run["spec_json"])
            if status == "ERROR" and run["attempt"] < run["max_attempts"]:
                final = "RETRY_WAIT"
                due = now + min(3600, spec.retry_base_seconds * 2 ** (run["attempt"] - 1))
            else:
                final = "FAILED" if status == "ERROR" else status
                due = now
            c.execute("""UPDATE runs SET status=?,due_at=?,lease_owner=NULL,lease_until=NULL,
                finished_at=?,result_json=?,last_error=? WHERE id=?""",
                (final,due,None if final=="RETRY_WAIT" else now,dumps(result) if result is not None else None,
                 (error or "")[:500] if error else None,run_id))
            c.execute("UPDATE attempts SET ended_at=?,status=?,error=? WHERE run_id=? AND number=?",
                      (now,final,(error or "")[:500] if error else None,run_id,run["attempt"]))
            self._event(c,run_id,final,{"attempt":run["attempt"],"error":(error or "")[:200]},now)
            if final=="SUCCEEDED" and result and result.get("output_path"):
                output_path=result["output_path"]
                c.execute("INSERT INTO dataset_versions(team,dataset,run_id,output_path,committed_at) VALUES (?,?,?,?,?)",
                          (run["team"],spec.output_dataset,run_id,output_path,now))
                c.execute("""INSERT INTO current_datasets(team,dataset,run_id,output_path,committed_at)
                  VALUES (?,?,?,?,?) ON CONFLICT(team,dataset) DO UPDATE SET
                    run_id=excluded.run_id,output_path=excluded.output_path,committed_at=excluded.committed_at""",
                          (run["team"],spec.output_dataset,run_id,output_path,now))
                for consumer in c.execute("SELECT * FROM pipelines WHERE team=?",(run["team"],)).fetchall():
                    consumer_spec=PipelineSpec.model_validate_json(consumer["spec_json"])
                    if consumer_spec.source_dataset==spec.output_dataset:
                        # The downstream run pins the *actual versioned artifact*, not
                        # an eventually updated "latest" pointer.
                        self._enqueue(c,consumer,f"upstream:{run_id}",now,source_override=output_path)
            if final != "RETRY_WAIT":
                self._lineage(c,run,"COMPLETE" if final=="SUCCEEDED" else "FAIL",now)
            return item(c.execute("SELECT * FROM runs WHERE id=?", (run_id,)).fetchone())

    def get_run(self, run_id: str, team: str) -> dict | None:
        with self.conn() as c:
            return item(c.execute("SELECT * FROM runs WHERE id=? AND team=?", (run_id,team)).fetchone())

    def list_runs(self, team: str, limit: int = 100) -> list[dict]:
        with self.conn() as c:
            return [item(r) for r in c.execute("SELECT * FROM runs WHERE team=? ORDER BY created_at DESC,id LIMIT ?",(team,min(limit,500)))]

    def run_events(self, run_id: str, team: str) -> list[dict]:
        with self.conn() as c:
            exists = c.execute("SELECT 1 FROM runs WHERE id=? AND team=?",(run_id,team)).fetchone()
            if not exists:
                raise KeyError("run not found")
            return [item(r) for r in c.execute("SELECT * FROM events WHERE run_id=? ORDER BY id",(run_id,))]

    def cancel(self, run_id: str, team: str, now: float | None = None) -> dict:
        now = now if now is not None else time.time()
        with self.conn(write=True) as c:
            run = c.execute("SELECT * FROM runs WHERE id=? AND team=?",(run_id,team)).fetchone()
            if not run:
                raise KeyError("run not found")
            if run["status"] not in ("QUEUED","RETRY_WAIT"):
                raise ValueError("only queued/retry-wait runs can be canceled")
            c.execute("UPDATE runs SET status='CANCELLED',finished_at=? WHERE id=?",(now,run_id))
            self._event(c,run_id,"CANCELLED",{},now)
            self._lineage(c,run,"ABORT",now)
            return item(c.execute("SELECT * FROM runs WHERE id=?",(run_id,)).fetchone())

    def history_stats(self, team: str) -> dict:
        with self.conn() as c:
            rows = c.execute("SELECT status,COUNT(*) AS n FROM runs WHERE team=? GROUP BY status",(team,)).fetchall()
            return {r["status"]:r["n"] for r in rows}

    def outbox_pending(self, limit: int = 100) -> list[dict]:
        with self.conn() as c:
            return [item(r) for r in c.execute("SELECT * FROM lineage_outbox WHERE delivered_at IS NULL ORDER BY id LIMIT ?",(limit,))]

    def outbox_mark(self, event_id: int, success: bool, error: str = "", now: float | None = None) -> None:
        now = now if now is not None else time.time()
        with self.conn(write=True) as c:
            if success:
                c.execute("UPDATE lineage_outbox SET delivered_at=?,tries=tries+1,last_error=NULL WHERE id=?",(now,event_id))
            else:
                c.execute("UPDATE lineage_outbox SET tries=tries+1,last_error=? WHERE id=?",(error[:500],event_id))

    def current_dataset(self, team: str, dataset: str) -> dict | None:
        with self.conn() as c:
            return item(c.execute("SELECT * FROM current_datasets WHERE team=? AND dataset=?",(team,dataset)).fetchone())

    def dataset_history(self, team: str, dataset: str) -> list[dict]:
        with self.conn() as c:
            return [item(r) for r in c.execute("""SELECT * FROM dataset_versions
                WHERE team=? AND dataset=? ORDER BY id DESC LIMIT 100""",(team,dataset))]

    def downstream(self, dataset: str, team: str) -> list[str]:
        # Graph derived from registered pipeline specifications; transitive closure.
        edges = []
        for p in self.list_pipelines(team):
            s = PipelineSpec.model_validate_json(p["spec_json"])
            edges.append((s.source_dataset,s.output_dataset))
        seen = {dataset}
        frontier = [dataset]
        while frontier:
            current=frontier.pop(0)
            for src,dest in edges:
                if src==current and dest not in seen:
                    seen.add(dest)
                    frontier.append(dest)
        seen.discard(dataset)
        return sorted(seen)
