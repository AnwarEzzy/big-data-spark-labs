from pathlib import Path
import json,time,os
from playwright.sync_api import sync_playwright
ROOT=Path(__file__).resolve().parents[1]
ART,CAP=ROOT/'artifacts',ROOT/'artifacts/captures'
CAP.mkdir(parents=True,exist_ok=True)
def attendre(phase):
    print('Attente phase :',phase,flush=True)
    limite=time.monotonic()+1800
    p=ART/(phase+'_request.json')
    while not p.exists():
        if time.monotonic()>limite:
            raise TimeoutError(phase)
        time.sleep(1)
    return json.loads(p.read_text(encoding='utf-8'))
with sync_playwright() as p:
    browser=p.chromium.launch(headless=True)
    page=browser.new_page(viewport={'width':1440,'height':1000},device_scale_factor=1)
    request=attendre('alertes')
    page.goto('http://127.0.0.1:8085/ui/clusters/tp05/all-topics/camions-alertes/messages',wait_until='domcontentloaded',timeout=60000)
    page.wait_for_timeout(2500)
    if request.get('debut_alertes',0)>0:
        page.get_by_placeholder('Offset',exact=True).fill(str(request['debut_alertes']))
    bouton=page.get_by_role('button',name='Submit',exact=False)
    if bouton.count():
        bouton.first.click()
    try:
        page.get_by_text('C-207',exact=False).first.wait_for(timeout=30000)
    except Exception:
        (ART/'kafka_ui_diagnostic.txt').write_text(page.locator('body').inner_text(),encoding='utf-8')
        page.screenshot(path=str(CAP/'kafka_diagnostic.png'),full_page=False)
        raise
    page.screenshot(path=str(CAP/'kafka_alertes.png'),full_page=False)
    print('Capture Kafka UI : deux alertes.',flush=True)
    (ART/'alertes_done.json').write_text('{"status":"ok"}',encoding='utf-8')
    request=attendre('final')
    ui=os.environ.get('TP05_SPARK_UI','http://127.0.0.1:4046')
    for route,name in [('/StreamingQuery/','spark_streaming.png'),('/stages/','spark_stages.png')]:
        page.goto(ui+route,wait_until='networkidle',timeout=60000)
        page.screenshot(path=str(CAP/name),full_page=False)
        print('Capture :',name,page.title(),flush=True)
    browser.close()
(ART/'final_done.json').write_text('{"status":"ok"}',encoding='utf-8')
