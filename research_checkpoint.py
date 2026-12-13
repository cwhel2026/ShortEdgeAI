"""Durable mark checkpoint: one PostgreSQL statement, identical SQLite semantics."""
def write_marks(db,chunk):
    if not chunk:return
    values=tuple(v for symbol,(ts,price) in chunk for v in (symbol,ts,price))
    if hasattr(db,"conn"):
        # Explicit input casts avoid unknown parameter types in a VALUES CTE.
        db.execute("""WITH incoming(symbol,ts,price) AS (VALUES """+
            ",".join(["(CAST(? AS TEXT),CAST(? AS DOUBLE PRECISION),CAST(? AS DOUBLE PRECISION))"]*len(chunk))+"""),
            saved AS (
                INSERT INTO research_prices(symbol,ts,price) SELECT symbol,ts,price FROM incoming
                ON CONFLICT(symbol) DO UPDATE SET ts=excluded.ts,price=excluded.price
                WHERE excluded.ts>=research_prices.ts RETURNING symbol
            )
            INSERT INTO dynamic_marks(symbol,ts) SELECT symbol,ts FROM incoming
            ON CONFLICT(symbol) DO UPDATE SET ts=excluded.ts
            WHERE excluded.ts>=dynamic_marks.ts""",values)
    else:
        db.execute("INSERT INTO research_prices VALUES "+",".join(["(?,?,?)"]*len(chunk))+
                   " ON CONFLICT(symbol) DO UPDATE SET ts=excluded.ts,price=excluded.price WHERE excluded.ts>=research_prices.ts",values)
        db.execute("INSERT INTO dynamic_marks VALUES "+",".join(["(?,?)"]*len(chunk))+
                   " ON CONFLICT(symbol) DO UPDATE SET ts=excluded.ts WHERE excluded.ts>=dynamic_marks.ts",
                   tuple(v for symbol,(ts,price) in chunk for v in (symbol,ts)))

def exit_health(db,now,worker_id=0,worker_count=1):
    from price_integrity import mark_details
    from paper_exit_policy import evaluate_exit
    from research_partition import partition_for_symbol
    counts={"open":0,"fresh":0,"missing":0,"stale_or_invalid":0,
            "current_mark_triggers":0,"recent_closed":0}
    venues={}
    problems=[]
    rows=db.execute("""SELECT p.*,m.ts AS mark_ts,m.price AS mark,r.leverage AS risk_leverage
        FROM research_positions p LEFT JOIN research_prices m ON m.symbol=p.symbol
        LEFT JOIN research_position_risk r ON r.id=p.id WHERE p.exit_ts IS NULL""").fetchall()
    for row in rows:
        p=dict(row)
        if worker_count>1 and partition_for_symbol(p["symbol"],worker_count)!=worker_id:continue
        counts["open"]+=1
        mark={"ts":p["mark_ts"],"price":p["mark"]} if p["mark_ts"] is not None else None
        status=mark_details(p,mark,now)["mark_status"]
        counts[status]+=1
        venue=p["symbol"].split(":")[0];venues[venue]=venues.get(venue,0)+1
        trigger=evaluate_exit(p,p["mark_ts"],p["mark"]) if status=="fresh" else None
        if trigger:counts["current_mark_triggers"]+=1
        if (status!="fresh" or trigger) and len(problems)<20:
            problems.append({"id":p["id"][:12],"symbol":p["symbol"],"mark_status":status,
                             "trigger":trigger.reason if trigger else None})
    for row in db.execute("SELECT symbol,COUNT(*) FROM research_positions WHERE exit_ts>=? AND exit_ts<=? GROUP BY symbol",(now-3600,now)):
        if worker_count==1 or partition_for_symbol(row[0],worker_count)==worker_id:counts["recent_closed"]+=row[1]
    return {**counts,"venues":venues,"problem_sample":problems,"note":"Current persisted mark only; not evidence of all intratrade prices."}


def flush_price_and_continuity(dynamic,coverage):
    """Commit marks and accepted sequence intervals together.

    Buffers remain intact if either write or COMMIT fails. The caller must
    not acknowledge stream events until this and other checkpoints succeed.
    """
    if dynamic.db is not coverage.db:
        raise ValueError("Shared database connection required")
    if not (dynamic.dirty_prices or dynamic.dirty_clocks or dynamic.dirty_excursions or coverage.dirty):
        return
    with dynamic.db:
        dynamic.write_price_checkpoint()
        coverage.write_checkpoint()
    dynamic.clear_price_checkpoint()
    coverage.dirty.clear()
