from .models import TaskStatus

class Scheduler:
    """Event-wakeable scheduler with periodic reconciliation as a safety net."""
    def __init__(self,store,prepare_branch,run_agent):
        self.store,self.prepare_branch,self.run_agent=store,prepare_branch,run_agent

    def on_task_state_changed(self,worker_id):
        # Call from the task-state event/webhook handler. Readiness and outbox
        # events are already persisted atomically by TaskStore.transition().
        return self.run_one(worker_id,reconcile=False)

    def run_one(self,worker_id,reconcile=True):
        if reconcile:
            self.store.refresh_ready()
        task=self.store.claim_next(worker_id)
        if task is None: return None
        try:
            self.prepare_branch(task)
            self.run_agent(task)
            return task.id
        except Exception as exc:
            self.store.transition(task.id,TaskStatus.FAILED,worker_id=worker_id,error=str(exc))
            raise


class OutboxDispatcher:
    """At-least-once dispatcher for transactional task.ready notifications.

    The callback should be idempotent: a process can crash after delivering an
    event but before acknowledging it, causing the same event to be delivered
    again after its lease expires.
    """
    def __init__(self, store, publish):
        self.store, self.publish = store, publish

    def dispatch_once(self, dispatcher_id, limit=100, lease_seconds=60):
        events = self.store.claim_ready_events(dispatcher_id, limit, lease_seconds)
        delivered = 0
        for event in events:
            try:
                self.publish(event)
            except Exception:
                self.store.release_ready_event(event["id"], dispatcher_id)
                continue
            if self.store.acknowledge_ready_event(event["id"], dispatcher_id):
                delivered += 1
        return delivered
