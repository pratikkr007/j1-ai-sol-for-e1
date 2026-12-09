import sqlite3
import time
from contextlib import closing
from .models import Task, TaskStatus, CompletionPolicy

class TaskStore:
    """SQLite task store with normalized dependencies, transactional outbox,
    atomic claims, leases and a strict global one-agent execution lock."""

    def __init__(self, database="e1_tasks.sqlite3"):
        self.database = str(database)
        with closing(self.connect()) as c:
            c.executescript("""
            CREATE TABLE IF NOT EXISTS tasks(
              id TEXT PRIMARY KEY, title TEXT NOT NULL, branch TEXT NOT NULL UNIQUE,
              base_branch TEXT NOT NULL, status TEXT NOT NULL,
              completion_policy TEXT NOT NULL DEFAULT 'merged',
              attempt INTEGER NOT NULL DEFAULT 0, lease_owner TEXT, lease_until REAL,
              last_error TEXT, created_at REAL NOT NULL);
            CREATE TABLE IF NOT EXISTS task_dependencies(
              task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
              depends_on TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
              PRIMARY KEY(task_id, depends_on), CHECK(task_id <> depends_on));
            CREATE INDEX IF NOT EXISTS idx_task_status ON tasks(status);
            CREATE INDEX IF NOT EXISTS idx_dependencies_parent ON task_dependencies(depends_on);
            CREATE TABLE IF NOT EXISTS agent_execution_lock(
              id INTEGER PRIMARY KEY CHECK(id=1), task_id TEXT, owner TEXT, lease_until REAL);
            INSERT OR IGNORE INTO agent_execution_lock(id,task_id,owner,lease_until)
              VALUES(1,NULL,NULL,NULL);
            CREATE TABLE IF NOT EXISTS scheduler_outbox(
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
              event_type TEXT NOT NULL, created_at REAL NOT NULL, dispatched_at REAL,
              claimed_by TEXT, claim_until REAL, attempts INTEGER NOT NULL DEFAULT 0);
            CREATE INDEX IF NOT EXISTS idx_outbox_pending ON scheduler_outbox(dispatched_at,id);
            """)
            # Lightweight forward migration for databases created by earlier versions.
            columns={r[1] for r in c.execute("PRAGMA table_info(scheduler_outbox)")}
            for name, definition in (("claimed_by", "TEXT"), ("claim_until", "REAL"),
                                     ("attempts", "INTEGER NOT NULL DEFAULT 0")):
                if name not in columns:
                    c.execute(f"ALTER TABLE scheduler_outbox ADD COLUMN {name} {definition}")

    def connect(self):
        c=sqlite3.connect(self.database,timeout=15,isolation_level=None)
        c.row_factory=sqlite3.Row
        c.execute("PRAGMA foreign_keys=ON")
        c.execute("PRAGMA busy_timeout=15000")
        return c

    @staticmethod
    def _satisfied(policy,status):
        policy,status=CompletionPolicy(policy),TaskStatus(status)
        if policy==CompletionPolicy.PR_GREEN:
            return status in {TaskStatus.PR_OPEN,TaskStatus.MERGED,TaskStatus.ACCEPTED}
        if policy==CompletionPolicy.MERGED:
            return status in {TaskStatus.MERGED,TaskStatus.ACCEPTED}
        return status==TaskStatus.ACCEPTED

    def _promote_ready(self,c):
        promoted=[]
        candidates=c.execute("SELECT id,completion_policy FROM tasks WHERE status='blocked'").fetchall()
        for task in candidates:
            parents=c.execute("""SELECT p.status FROM task_dependencies d
                JOIN tasks p ON p.id=d.depends_on WHERE d.task_id=?""",(task["id"],)).fetchall()
            if all(self._satisfied(task["completion_policy"],p["status"]) for p in parents):
                changed=c.execute("UPDATE tasks SET status='ready' WHERE id=? AND status='blocked'",
                                  (task["id"],)).rowcount
                if changed:
                    promoted.append(task["id"])
                    c.execute("""INSERT INTO scheduler_outbox(task_id,event_type,created_at)
                                  VALUES(?,?,?)""",(task["id"],"task.ready",time.time()))
        return promoted

    def add_task(self,task_id,title,branch,base_branch="main",
                 completion_policy=CompletionPolicy.MERGED):
        with closing(self.connect()) as c:
            c.execute("BEGIN IMMEDIATE")
            try:
                c.execute("""INSERT INTO tasks(id,title,branch,base_branch,status,
                  completion_policy,created_at) VALUES(?,?,?,?,?,?,?)""",
                  (task_id,title,branch,base_branch,TaskStatus.BLOCKED.value,
                   CompletionPolicy(completion_policy).value,time.time()))
                c.execute("COMMIT")
            except Exception:
                c.execute("ROLLBACK"); raise

    def add_dependency(self,task_id,depends_on):
        if task_id==depends_on: raise ValueError("Self-dependency is not allowed")
        with closing(self.connect()) as c:
            c.execute("BEGIN IMMEDIATE")
            try:
                ids=c.execute("SELECT id FROM tasks WHERE id IN (?,?)",(task_id,depends_on)).fetchall()
                if len(ids)!=2: raise KeyError("Both task IDs must exist")
                cycle=c.execute("""
                  WITH RECURSIVE reach(id) AS (
                    SELECT depends_on FROM task_dependencies WHERE task_id=?
                    UNION SELECT d.depends_on FROM task_dependencies d JOIN reach r ON d.task_id=r.id)
                  SELECT 1 FROM reach WHERE id=? LIMIT 1
                """,(depends_on,task_id)).fetchone()
                if cycle: raise ValueError("Dependency would create a cycle")
                c.execute("INSERT INTO task_dependencies VALUES(?,?)",(task_id,depends_on))
                # Adding a prerequisite must revoke prior readiness if the task
                # has not started yet.
                c.execute("UPDATE tasks SET status='blocked' WHERE id=? AND status='ready'",
                          (task_id,))
                parent_branch=c.execute("SELECT branch FROM tasks WHERE id=?",(depends_on,)).fetchone()["branch"]
                count=c.execute("SELECT COUNT(*) FROM task_dependencies WHERE task_id=?",(task_id,)).fetchone()[0]
                c.execute("UPDATE tasks SET base_branch=? WHERE id=?",
                          (parent_branch if count==1 else "__MULTIPLE_PARENTS__",task_id))
                self._promote_ready(c)
                c.execute("COMMIT")
            except Exception:
                c.execute("ROLLBACK"); raise

    def get_task(self,task_id):
        with closing(self.connect()) as c:
            r=c.execute("SELECT * FROM tasks WHERE id=?",(task_id,)).fetchone()
        if not r: raise KeyError(task_id)
        return Task(r["id"],r["title"],r["branch"],r["base_branch"],TaskStatus(r["status"]),
                    CompletionPolicy(r["completion_policy"]),r["attempt"],r["lease_owner"],
                    r["lease_until"],r["last_error"])

    def refresh_ready(self):
        """Periodic reconciliation fallback; event creation and promotion are atomic."""
        with closing(self.connect()) as c:
            c.execute("BEGIN IMMEDIATE")
            try:
                result=self._promote_ready(c); c.execute("COMMIT"); return result
            except Exception:
                c.execute("ROLLBACK"); raise

    def claim_ready_events(self,dispatcher_id,limit=100,lease_seconds=60):
        """Lease pending outbox rows; expired claims are safely eligible for redelivery."""
        now=time.time()
        with closing(self.connect()) as c:
            c.execute("BEGIN IMMEDIATE")
            try:
                rows=c.execute("""SELECT id,task_id,event_type,created_at FROM scheduler_outbox
                    WHERE dispatched_at IS NULL AND (claimed_by IS NULL OR claim_until<?)
                    ORDER BY id LIMIT ?""",(now,limit)).fetchall()
                ids=[r["id"] for r in rows]
                for event_id in ids:
                    c.execute("""UPDATE scheduler_outbox SET claimed_by=?,claim_until=?,
                        attempts=attempts+1 WHERE id=? AND dispatched_at IS NULL""",
                        (dispatcher_id,now+lease_seconds,event_id))
                c.execute("COMMIT")
                return [dict(r) for r in rows]
            except Exception:
                c.execute("ROLLBACK"); raise

    def acknowledge_ready_event(self,event_id,dispatcher_id=None):
        with closing(self.connect()) as c:
            if dispatcher_id is None:
                changed=c.execute("""UPDATE scheduler_outbox SET dispatched_at=?,claimed_by=NULL,
                    claim_until=NULL WHERE id=? AND dispatched_at IS NULL""",(time.time(),event_id))
            else:
                changed=c.execute("""UPDATE scheduler_outbox SET dispatched_at=?,claimed_by=NULL,
                    claim_until=NULL WHERE id=? AND dispatched_at IS NULL AND claimed_by=?""",
                    (time.time(),event_id,dispatcher_id))
            return changed.rowcount==1

    def release_ready_event(self,event_id,dispatcher_id):
        with closing(self.connect()) as c:
            return c.execute("""UPDATE scheduler_outbox SET claimed_by=NULL,claim_until=NULL
                WHERE id=? AND dispatched_at IS NULL AND claimed_by=?""",
                (event_id,dispatcher_id)).rowcount==1

    def pending_ready_events(self,limit=100):
        with closing(self.connect()) as c:
            rows=c.execute("""SELECT id,task_id,event_type,created_at,attempts FROM scheduler_outbox
                WHERE dispatched_at IS NULL ORDER BY id LIMIT ?""",(limit,)).fetchall()
        return [dict(r) for r in rows]

    def claim_next(self,worker_id,lease_seconds=300):
        now=time.time()
        with closing(self.connect()) as c:
            c.execute("BEGIN IMMEDIATE")
            try:
                expired=c.execute("SELECT id FROM tasks WHERE status='running' AND lease_until<?",
                                  (now,)).fetchall()
                for row in expired:
                    c.execute("""UPDATE tasks SET status='ready',lease_owner=NULL,lease_until=NULL
                                 WHERE id=? AND status='running'""",(row["id"],))
                c.execute("""UPDATE agent_execution_lock SET task_id=NULL,owner=NULL,lease_until=NULL
                    WHERE id=1 AND lease_until IS NOT NULL AND lease_until<?""",(now,))
                lock=c.execute("SELECT task_id FROM agent_execution_lock WHERE id=1").fetchone()
                if lock["task_id"] is not None:
                    c.execute("COMMIT"); return None
                r=c.execute("SELECT id FROM tasks WHERE status='ready' ORDER BY created_at,id LIMIT 1").fetchone()
                if not r: c.execute("COMMIT"); return None
                until=now+lease_seconds
                changed=c.execute("""UPDATE tasks SET status='running',attempt=attempt+1,
                    lease_owner=?,lease_until=?,last_error=NULL WHERE id=? AND status='ready'""",
                    (worker_id,until,r["id"]))
                if changed.rowcount!=1: c.execute("ROLLBACK"); return None
                c.execute("""UPDATE agent_execution_lock SET task_id=?,owner=?,lease_until=?
                    WHERE id=1 AND task_id IS NULL""",(r["id"],worker_id,until))
                if c.execute("SELECT changes()").fetchone()[0]!=1:
                    c.execute("ROLLBACK"); return None
                c.execute("COMMIT")
                return self.get_task(r["id"])
            except Exception:
                c.execute("ROLLBACK"); raise

    def transition(self,task_id,new_status,worker_id=None,error=None,checks_green=False):
        allowed={
          TaskStatus.RUNNING:{TaskStatus.PR_OPEN,TaskStatus.FAILED},
          TaskStatus.PR_OPEN:{TaskStatus.MERGED,TaskStatus.FAILED,TaskStatus.ABANDONED},
          TaskStatus.MERGED:{TaskStatus.ACCEPTED},
          TaskStatus.FAILED:{TaskStatus.READY,TaskStatus.ABANDONED}}
        new_status=TaskStatus(new_status)
        with closing(self.connect()) as c:
            c.execute("BEGIN IMMEDIATE")
            try:
                r=c.execute("SELECT status,lease_owner FROM tasks WHERE id=?",(task_id,)).fetchone()
                if not r: raise KeyError(task_id)
                old=TaskStatus(r["status"])
                if new_status not in allowed.get(old,set()):
                    raise ValueError(f"Invalid transition {old.value} -> {new_status.value}")
                if old==TaskStatus.RUNNING and (not worker_id or r["lease_owner"]!=worker_id):
                    raise PermissionError("The current worker must own this task lease")
                if old==TaskStatus.RUNNING and new_status==TaskStatus.PR_OPEN and not checks_green:
                    raise ValueError("PR_OPEN requires an explicit green-checks attestation")
                c.execute("""UPDATE tasks SET status=?,lease_owner=NULL,lease_until=NULL,
                    last_error=? WHERE id=?""",(new_status.value,error,task_id))
                if old==TaskStatus.RUNNING:
                    c.execute("""UPDATE agent_execution_lock SET task_id=NULL,owner=NULL,lease_until=NULL
                        WHERE id=1 AND task_id=? AND owner=?""",(task_id,r["lease_owner"]))
                # Promotion and outbox notification commit with the state transition.
                promoted=self._promote_ready(c)
                c.execute("COMMIT"); return promoted
            except Exception:
                c.execute("ROLLBACK"); raise

    def retry(self,task_id):
        """Retry a failed task without bypassing prerequisites or readiness events."""
        with closing(self.connect()) as c:
            c.execute("BEGIN IMMEDIATE")
            try:
                row=c.execute("SELECT status FROM tasks WHERE id=?",(task_id,)).fetchone()
                if not row: raise KeyError(task_id)
                if TaskStatus(row["status"])!=TaskStatus.FAILED:
                    raise ValueError("Only failed tasks can be retried")
                c.execute("UPDATE tasks SET status='blocked',last_error=NULL WHERE id=?",(task_id,))
                promoted=self._promote_ready(c)
                c.execute("COMMIT")
                return task_id in promoted
            except Exception:
                c.execute("ROLLBACK"); raise
