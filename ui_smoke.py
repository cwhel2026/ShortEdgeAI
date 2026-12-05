"""Browser integration against the real local API and an isolated test database."""
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path
import httpx
from playwright.sync_api import sync_playwright
from factory import Factory
from dynamic import DynamicWorker
from operations import initialize

def main():
    with tempfile.TemporaryDirectory() as directory:
        path=str(Path(directory)/'test.sqlite');initialize(path)
        f=Factory(path);w=DynamicWorker(path)
        spec={'direction':'long','entries':{'long':[{'feature':'rsi','frame':5,'op':'<','value':30}]},'stop_pct':.05,'target_pct':.1,'hold_seconds':60}
        id=f.register(spec,'Test hypothesis <script>window.bad=true</script>');w.activate(id,spec)
        with w.db:
            w.db.execute('INSERT INTO equity_history VALUES(?,?,?,?)',(id,100,10000,10000))
            w.db.execute('INSERT INTO equity_history VALUES(?,?,?,?)',(id,200,10001,10001))
        w.db.close();f.db.close()
        env={**os.environ,'DATABASE_URL':'','PAPER_DB':path,'TRADE_DB':path,'DASHBOARD_TOKEN':'ui-test','OPENAI_API_KEY':'not-a-real-key','STRATEGY_MODEL':'test-only'}
        proc=subprocess.Popen([sys.executable,'-m','uvicorn','app:app','--host','127.0.0.1','--port','8766'],env=env,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        try:
            for _ in range(100):
                try:
                    if httpx.get('http://127.0.0.1:8766/health',trust_env=False).status_code==200:break
                except httpx.HTTPError:pass
                time.sleep(.1)
            with sync_playwright() as p:
                browser=p.chromium.launch(headless=True)
                for width in (390,1280):
                    page=browser.new_page(viewport={'width':width,'height':844})
                    errors=[];page.on('pageerror',lambda e:errors.append(str(e)))
                    page.goto('http://127.0.0.1:8766')
                    page.get_by_label('Access token').fill('ui-test')
                    page.get_by_role('button',name='Unlock workspace').click()
                    page.wait_for_function("document.getElementById('connection').textContent.startsWith('Updated')")
                    for name in ['AI Research Lab','Backtesting','Leaderboards','Paper Accounts','Market Radar','System Operations','Overview']:
                        page.get_by_role('button',name=name,exact=True).click()
                        page.wait_for_function("document.getElementById('connection').textContent.startsWith('Updated')")
                        assert page.evaluate('document.documentElement.scrollWidth<=window.innerWidth'),name
                        if name=='Leaderboards':
                            page.get_by_label('Trading style').select_option(label='scalp')
                            page.get_by_role('button',name='Inspect hypothesis & evidence').click()
                            page.wait_for_selector('#detail h2')
                            assert page.evaluate('window.bad===undefined')
                        if name=='Paper Accounts':
                            page.get_by_role('button',name='Show equity history & exits').click()
                            page.wait_for_selector('svg polyline')
                    page.get_by_role('button',name='+ Generate 20 strategies').click()
                    page.wait_for_function("document.getElementById('connection').textContent.startsWith('Batch queued')")
                    assert not errors,errors
                    Path('artifacts').mkdir(exist_ok=True)
                    page.screenshot(path=f'artifacts/dashboard-{width}.png',full_page=True)
                    page.get_by_role('button',name='Lock',exact=True).click()
                    assert page.get_by_role('button',name='Unlock workspace').is_visible()
                    page.close()
                browser.close()
            print('Browser checks passed: mobile/desktop, seven sections, filters, details, chart, queued generation, lock, XSS text, overflow.')
        finally:
            proc.terminate();proc.wait(timeout=10)
if __name__=='__main__':main()
