from pathlib import Path
from playwright.sync_api import sync_playwright

ROOT = Path(__file__).resolve().parents[1]
html = ROOT / 'artifacts' / 'TP05_Anwar_Ezzirani_G4.html'
pdf = ROOT / 'Compte_rendu_TP05_Anwar_Ezzirani_G4.pdf'
CSS = '''
@page { size: A4; margin: 16mm 13mm 18mm 13mm; }
html, body { background: white !important; color: #182d3b !important; }
body { font-family: Arial, sans-serif !important; font-size: 10pt !important; }
main { max-width: none !important; padding: 0 !important; }
.jp-Notebook { padding: 0 !important; }
.jp-Cell { padding: 2px 0 !important; margin: 0 0 8px !important; }
.jp-Cell-inputWrapper, .jp-Cell-outputWrapper { display: block !important; }
.jp-InputArea { display: block !important; }
.jp-InputPrompt, .jp-OutputPrompt { display: none !important; }
.jp-RenderedHTMLCommon { font-size: 10pt !important; line-height: 1.45 !important; }
.jp-RenderedHTMLCommon h1 { color: #126d78; font-size: 27pt; }
.jp-RenderedHTMLCommon h2 { color: #126d78; font-size: 17pt; margin-top: 20px; }
.jp-RenderedHTMLCommon h3 { color: #182d3b; font-size: 12pt; }
h1, h2, h3 { break-after: avoid; }
p, li { orphans: 3; widows: 3; }
.jp-InputArea-editor { background: #f3f6f8 !important; border: 1px solid #dce5e9 !important; padding: 8px !important; }
pre, code { font-family: 'Consolas', 'Courier New', monospace !important; font-size: 7.5pt !important; }
pre { white-space: pre-wrap !important; overflow-wrap: anywhere !important; word-break: break-word !important; line-height: 1.35 !important; }
.jp-OutputArea-output { overflow: visible !important; max-height: none !important; }
.jp-RenderedImage img { max-width: 100% !important; max-height: 235mm !important; object-fit: contain !important; }
.jp-RenderedImage { break-inside: avoid; text-align: center; }
.jp-OutputArea-child:has(.jp-RenderedMarkdown) { break-after: avoid; }
table { font-size: 8pt !important; }
a { color: #126d78; overflow-wrap: anywhere; }
'''
with sync_playwright() as p:
    browser = p.chromium.launch(headless=True)
    page = browser.new_page(viewport={'width':1200, 'height':1000})
    page.goto(html.as_uri(), wait_until='networkidle', timeout=60000)
    page.add_style_tag(content=CSS)
    page.emulate_media(media='print')
    page.pdf(path=str(pdf), format='A4', print_background=True, display_header_footer=True,
             header_template='<div></div>',
             footer_template='<div style="width:100%;font:8px Arial;color:#607580;padding:0 45px;display:flex;justify-content:space-between;"><span>Anwar Ezzirani · G4 · 5IIR Data Science &amp; AI — TP05 Kafka et Streaming</span><span><span class="pageNumber"></span> / <span class="totalPages"></span></span></div>',
             margin={'top':'16mm','right':'13mm','bottom':'18mm','left':'13mm'}, prefer_css_page_size=True)
    browser.close()
print('PDF créé :', pdf.name, '|', pdf.stat().st_size, 'octets')
