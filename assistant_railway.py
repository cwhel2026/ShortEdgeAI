"""Optional Railway observation gateway. Only fixed queries; never returns tokens or raw logs."""
import os
import time
import httpx

URL="https://backboard.railway.com/graphql/v2"
IDENTITY="query { projectToken { projectId environmentId } }"
ENVIRONMENT="""query Environment($id: String!) { environment(id: $id) { id name
 serviceInstances { edges { node { serviceName latestDeployment { id status } } } } } }"""
LOGS="""query DeploymentLogs($deploymentId: String!, $limit: Int) {
 deploymentLogs(deploymentId:$deploymentId,limit:$limit) { timestamp severity message } }"""
# The model receives classified events, never arbitrary log contents. Even an
# innocuous-looking log line can contain exchange keys, tokens or user data.
EVENTS={
 "database_lock":("database lock","lock contention","deadlock"),
 "database_error":("psycopg","connection refused","database unavailable"),
 "collector_stale":("collector unavailable","collector stale"),
 "feed_failure":("feed failed","market rankings unavailable"),
 "feed_active":("active feed |",),
 "telegram_conflict":("telegram conflict","409 conflict"),
 "live_executor_error":("live executor crashed","live execution failed"),
 "protection_error":("protection failed","protection unverified"),
 "rate_limit":("rate limit","too many requests"),
 "worker_started":("worker started","telegram polling started"),
 "queue_lag":("queue lag","queue backlog"),
}

def _query(client,token,query,variables=None):
    response=client.post(URL,headers={"Project-Access-Token":token},json={"query":query,"variables":variables or {}})
    response.raise_for_status()
    body=response.json()
    if body.get("errors") or not isinstance(body.get("data"),dict):
        raise RuntimeError("Railway query unavailable")
    return body["data"]

def classify_logs(rows):
    result=[]
    for row in rows:
        msg=str(row.get("message","")).lower()
        severity=str(row.get("severity","")).lower()
        kind=next((name for name,patterns in EVENTS.items() if any(p in msg for p in patterns)),None)
        if kind is None and severity in ("error","warn","warning"):
            kind="unclassified_warning_or_error"
        if kind:
            result.append({"timestamp":row.get("timestamp"),"severity":severity if severity in ("debug","info","warn","warning","error") else "unknown","event":kind})
    return result

def observe(service=None,*,client=None):
    token=os.environ.get("EDGE_RAILWAY_PROJECT_TOKEN")
    project=os.environ.get("RAILWAY_PROJECT_ID")
    environment=os.environ.get("RAILWAY_ENVIRONMENT_ID")
    if not token or not project or not environment:
        return {"available":False,"reason":"Railway observation token not configured"}
    own_client=client is None
    client=client or httpx.Client(timeout=5,follow_redirects=False)
    try:
        scope=_query(client,token,IDENTITY).get("projectToken") or {}
        if scope.get("projectId")!=project or scope.get("environmentId")!=environment:
            return {"available":False,"reason":"Railway token scope mismatch"}
        data=_query(client,token,ENVIRONMENT,{"id":environment}).get("environment")
        if not data or data.get("id")!=environment:
            return {"available":False,"reason":"Railway environment unavailable"}
        services=[]
        for edge in data.get("serviceInstances",{}).get("edges",[]):
            node=edge.get("node",{})
            deployment=node.get("latestDeployment") or {}
            services.append({"name":node.get("serviceName"),"deployment_id":deployment.get("id"),"status":deployment.get("status")})
        result={"available":True,"observed_ts":time.time(),"environment":data.get("name"),"services":services[:50]}
        if service:
            matches=[s for s in services if str(s["name"]).lower()==str(service).strip().lower()]
            if len(matches)!=1 or not matches[0]["deployment_id"]:
                result["logs"]={"available":False,"reason":"Select an exact service name from inventory"}
            else:
                rows=_query(client,token,LOGS,{"deploymentId":matches[0]["deployment_id"],"limit":50}).get("deploymentLogs",[])
                result["logs"]={"service":matches[0]["name"],"lines_examined":len(rows),"events":classify_logs(rows),
                    "note":"Latest 50 runtime log lines classified without exposing raw text. No matching event does not prove absence of errors."}
        return result
    except Exception:
        return {"available":False,"reason":"Railway read failed; do not infer deployment health"}
    finally:
        if own_client: client.close()
