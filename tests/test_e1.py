import os, subprocess, tempfile, threading, unittest
from pathlib import Path
from e1_runner import TaskStore, Scheduler, OutboxDispatcher, TaskStatus, CompletionPolicy, GitBranchPreparer

class E1Tests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.s=TaskStore(Path(self.tmp.name)/"db.sqlite")
    def tearDown(self): self.tmp.cleanup()
    def pair(self, policy=CompletionPolicy.MERGED):
        self.s.add_task("A","schema","branch-a")
        self.s.add_task("B","api","branch-b",completion_policy=policy)
        self.s.add_dependency("B","A")
        self.assertEqual(self.s.get_task("B").base_branch, "branch-a")
    def test_child_waits_for_merge(self):
        self.pair(); self.s.refresh_ready()
        self.assertEqual(self.s.get_task("B").status,TaskStatus.BLOCKED)
        self.s.claim_next("w"); self.s.transition("A",TaskStatus.PR_OPEN,worker_id="w",checks_green=True)
        self.s.refresh_ready(); self.assertEqual(self.s.get_task("B").status,TaskStatus.BLOCKED)
        self.s.transition("A",TaskStatus.MERGED); self.s.refresh_ready()
        self.assertEqual(self.s.get_task("B").status,TaskStatus.READY)
    def test_pr_green_policy(self):
        self.pair(CompletionPolicy.PR_GREEN); self.s.refresh_ready(); self.s.claim_next("w")
        self.s.transition("A",TaskStatus.PR_OPEN,worker_id="w",checks_green=True); self.s.refresh_ready()
        self.assertEqual(self.s.get_task("B").status,TaskStatus.READY)
    def test_cycle_and_self_edge_rejected(self):
        for x in "ABC": self.s.add_task(x,x,"branch-"+x)
        self.s.add_dependency("B","A"); self.s.add_dependency("C","B")
        with self.assertRaises(ValueError): self.s.add_dependency("A","C")
        with self.assertRaises(ValueError): self.s.add_dependency("A","A")
    def test_failed_parent_does_not_unlock_child(self):
        self.pair(); self.s.refresh_ready(); self.s.claim_next("w")
        self.s.transition("A",TaskStatus.FAILED,worker_id="w",error="tests failed")
        self.s.refresh_ready(); self.assertEqual(self.s.get_task("B").status,TaskStatus.BLOCKED)
    def test_abandoned_parent_does_not_unlock_child(self):
        self.pair(); self.s.refresh_ready(); self.s.claim_next("w")
        self.s.transition("A",TaskStatus.PR_OPEN,worker_id="w",checks_green=True)
        self.s.transition("A",TaskStatus.ABANDONED); self.s.refresh_ready()
        self.assertEqual(self.s.get_task("B").status,TaskStatus.BLOCKED)
    def test_only_one_worker_claims_task(self):
        self.s.add_task("A","a","branch-a")
        self.s.add_task("B","b","branch-b")
        self.s.refresh_ready()
        claims=[]; barrier=threading.Barrier(3)
        def f(w): barrier.wait(); claims.append(self.s.claim_next(w))
        ts=[threading.Thread(target=f,args=(f"w{i}",)) for i in range(2)]
        [t.start() for t in ts]; barrier.wait(); [t.join() for t in ts]
        self.assertEqual(sum(x is not None for x in claims),1)
        self.assertIsNone(self.s.claim_next("third-worker"),
                          "a second independent task must wait for the active agent")

    def test_global_lock_releases_after_agent_finishes(self):
        self.s.add_task("A","a","branch-a")
        self.s.add_task("B","b","branch-b")
        self.s.refresh_ready()
        first=self.s.claim_next("w1")
        self.assertEqual(first.id,"A")
        self.assertIsNone(self.s.claim_next("w2"))
        self.s.transition("A",TaskStatus.PR_OPEN,worker_id="w1",checks_green=True)
        second=self.s.claim_next("w2")
        self.assertEqual(second.id,"B")
    def test_branch_preparation_precedes_agent(self):
        self.s.add_task("A","a","branch-a",base_branch="main")
        events=[]; runner=Scheduler(self.s,lambda t:events.append(("branch",t.branch,t.base_branch)),
                                    lambda t:events.append(("agent",t.id)))
        runner.run_one("w")
        self.assertEqual(events,[("branch","branch-a","main"),("agent","A")])
    def test_real_git_branch_is_created_from_parent_branch_head(self):
        repo=Path(self.tmp.name)/"repo"
        repo.mkdir()
        def git(*args):
            return subprocess.run(["git","-C",str(repo),*args],check=True,
                                  text=True,capture_output=True).stdout.strip()
        git("init","-b","main")
        git("config","user.email","test@example.com")
        git("config","user.name","E1 Test")
        (repo/"schema.txt").write_text("column\n")
        git("add","schema.txt"); git("commit","-m","add column")
        parent_commit=git("rev-parse","HEAD")
        preparer=GitBranchPreparer(repo)
        parent=type("TaskLike",(),{"id":"A","branch":"feature/add-column","base_branch":"main"})()
        preparer(parent)
        (repo/"schema.txt").write_text("column\n# committed by A\n")
        git("add","schema.txt"); git("commit","-m","finish A")
        a_head=git("rev-parse","HEAD")
        child=type("TaskLike",(),{"id":"B","branch":"feature/api-endpoint",
                                  "base_branch":"feature/add-column"})()
        preparer(child)
        self.assertEqual(git("rev-parse","HEAD"),a_head)
        self.assertEqual(git("rev-parse","feature/api-endpoint"),a_head)
        self.assertNotEqual(a_head,parent_commit)


    def test_accepted_policy_waits_for_explicit_acceptance(self):
        self.pair(CompletionPolicy.ACCEPTED)
        self.s.refresh_ready()
        self.s.claim_next("w")
        self.s.transition("A", TaskStatus.PR_OPEN, worker_id="w",checks_green=True)
        self.s.transition("A", TaskStatus.MERGED)
        self.s.refresh_ready()
        self.assertEqual(self.s.get_task("B").status, TaskStatus.BLOCKED)
        promoted = self.s.transition("A", TaskStatus.ACCEPTED)
        self.assertEqual(promoted, ["B"])
        self.assertEqual(self.s.get_task("B").status, TaskStatus.READY)

    def test_readiness_event_is_written_atomically_and_acknowledged(self):
        self.pair()
        self.s.refresh_ready()
        # Consume the initial "A is ready" notification before testing B's event.
        for event in self.s.pending_ready_events():
            self.s.acknowledge_ready_event(event["id"])
        self.s.claim_next("w")
        self.s.transition("A", TaskStatus.PR_OPEN, worker_id="w",checks_green=True)
        self.s.transition("A", TaskStatus.MERGED)
        events = self.s.pending_ready_events()
        self.assertEqual([e["task_id"] for e in events], ["B"])
        self.assertEqual(events[0]["event_type"], "task.ready")
        self.assertTrue(self.s.acknowledge_ready_event(events[0]["id"]))
        self.assertEqual(self.s.pending_ready_events(), [])

    def test_event_wakeup_starts_newly_unblocked_task(self):
        self.pair()
        self.s.refresh_ready()
        self.s.claim_next("w")
        self.s.transition("A", TaskStatus.PR_OPEN, worker_id="w",checks_green=True)
        self.s.transition("A", TaskStatus.MERGED)
        events = []
        runner = Scheduler(self.s, lambda t: events.append(("branch", t.base_branch)),
                           lambda t: events.append(("agent", t.id)))
        self.assertEqual(runner.on_task_state_changed("event-worker"), "B")
        self.assertEqual(events, [("branch", "branch-a"), ("agent", "B")])

    def test_dependency_added_to_ready_task_blocks_it_again(self):
        self.s.add_task("A", "parent", "branch-a")
        self.s.add_task("B", "child", "branch-b")
        self.s.refresh_ready()
        self.assertEqual(self.s.get_task("B").status, TaskStatus.READY)
        self.s.add_dependency("B", "A")
        self.assertEqual(self.s.get_task("B").status, TaskStatus.BLOCKED)


    def test_pr_open_requires_explicit_green_checks(self):
        self.s.add_task("A", "a", "branch-a")
        self.s.refresh_ready(); self.s.claim_next("w")
        with self.assertRaises(ValueError):
            self.s.transition("A", TaskStatus.PR_OPEN, worker_id="w")
        self.s.transition("A", TaskStatus.PR_OPEN, worker_id="w", checks_green=True)

    def test_outbox_dispatcher_acknowledges_success_and_retries_failure(self):
        self.s.add_task("A", "a", "branch-a"); self.s.refresh_ready()
        seen=[]
        def flaky(event):
            seen.append(event["task_id"])
            if len(seen)==1: raise RuntimeError("temporary publisher failure")
        dispatcher=OutboxDispatcher(self.s, flaky)
        self.assertEqual(dispatcher.dispatch_once("dispatcher-1"), 0)
        self.assertEqual(len(self.s.pending_ready_events()), 1)
        self.assertEqual(dispatcher.dispatch_once("dispatcher-1"), 1)
        self.assertEqual(seen, ["A", "A"])
        self.assertEqual(self.s.pending_ready_events(), [])

    def test_retry_does_not_bypass_unsatisfied_dependencies(self):
        self.pair(); self.s.refresh_ready(); self.s.claim_next("w")
        self.s.transition("A", TaskStatus.FAILED, worker_id="w", error="failed")
        # A is a root task and can be retried; its child remains blocked.
        self.assertTrue(self.s.retry("A"))
        self.assertEqual(self.s.get_task("A").status, TaskStatus.READY)
        self.assertEqual(self.s.get_task("B").status, TaskStatus.BLOCKED)

    def test_lease_owner_required(self):
        self.s.add_task("A","a","branch-a"); self.s.refresh_ready(); self.s.claim_next("w1")
        with self.assertRaises(PermissionError):
            self.s.transition("A",TaskStatus.FAILED,worker_id="w2")
if __name__=="__main__": unittest.main()
