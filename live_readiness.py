"""Read-only readiness report. Never enables trading."""
import math

REQUIRED=("private_auth","account_snapshot","position_reconciliation","order_reconciliation",
          "protective_order_verification","emergency_management","persistent_journal",
          "execution_integration_test","operator_activation")

def readiness(evidence,now):
    checks={}
    for key in REQUIRED:
        item=evidence.get(key,{})
        try:
            age=float(now)-float(item["checked_at"])
            ttl=3 if key in ("account_snapshot","position_reconciliation","order_reconciliation","protective_order_verification") else 900
            valid=math.isfinite(age) and 0<=age<=ttl and item.get("passed") is True
        except (KeyError,TypeError,ValueError,OverflowError):
            valid=False
        checks[key]=valid
    return {"checks":checks,"missing":[k for k,v in checks.items() if not v],
            "preflight_ready":all(checks.values()),"execution_enabled":False}
