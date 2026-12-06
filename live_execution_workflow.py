"""Simulation-only orchestration. No private API or real orders."""
from live_execution_guard import preflight
from live_reconciliation import reconcile
from live_protection import verify_protection

class SimulatedExecution:
    def __init__(self,journal):
        self.journal=journal

    def run(self,owner,signal,intent,settings,state,preview,observation,position,orders,now):
        preflight(settings,state,preview,now)
        cid=self.journal.reserve(owner,signal,"entry")
        # Mark uncertain before processing any external-style observation.
        self.journal.transition(cid,"reserved","unknown")
        expected=dict(intent,client_id=cid)
        result=reconcile(expected,observation)
        status=result["state"]
        if status=="unknown":
            return {"client_id":cid,"block_entries":True,"simulation_only":True}
        if status in ("open","partial"):
            self.journal.transition(cid,"unknown","submitted",result["exchange_id"])
            return {"client_id":cid,"block_entries":True,"simulation_only":True,"reconciliation":result}
        protection=None
        if result["requires_protection"]:
            if position is None or str(position.get("quantity"))!=result["filled_quantity"]:
                return {"client_id":cid,"block_entries":True,"simulation_only":True,"reconciliation":result}
            protection=verify_protection(position,orders,now)
            if not protection["protected"]:
                return {"client_id":cid,"block_entries":True,"simulation_only":True,"protection":protection}
        self.journal.transition(cid,"unknown",status,result["exchange_id"])
        return {"client_id":cid,"block_entries":result["block_entries"],"simulation_only":True,
                "reconciliation":result,"protection":protection}
