from pathlib import Path
import os,sys,time,json,platform
ROOT=Path(__file__).resolve().parents[1]
os.chdir(ROOT)
base=Path('/usr/local/spark/python')
py4j=next((base/'lib').glob('py4j-*-src.zip'))
os.environ['PYTHONPATH']=str(base)+':'+str(py4j)
os.environ['PYSPARK_PYTHON']=sys.executable
os.environ['PYSPARK_DRIVER_PYTHON']=sys.executable
os.environ['TP05_CAPTURE']='1'
sys.path[:0]=[str(base),str(py4j)]
import nbformat,requests
from nbclient import NotebookClient
from nbconvert import HTMLExporter
path=ROOT/'tp_streaming.ipynb'
nb=nbformat.read(path,as_version=4)
nb.metadata.language_info={'name':'python','version':platform.python_version(),
    'mimetype':'text/x-python','file_extension':'.py','pygments_lexer':'ipython3'}
client=NotebookClient(nb,timeout=900,kernel_name='python3',resources={'metadata':{'path':str(ROOT)}})
try:
    with client.setup_kernel():
        for i,cell in enumerate(nb.cells):
            if cell.cell_type=='code':
                print(f'Exécution cellule {i+1}/{len(nb.cells)}',flush=True)
            client.execute_cell(cell,i)
            nbformat.write(nb,path)
        print('Notebook entièrement exécuté.',flush=True)
        apps=requests.get('http://127.0.0.1:4040/api/v1/applications',timeout=15).json()
        app_id=apps[0]['id']
        for endpoint in ('jobs','stages','environment'):
            r=requests.get(f'http://127.0.0.1:4040/api/v1/applications/{app_id}/{endpoint}',timeout=20)
            r.raise_for_status()
            (ROOT/'artifacts'/('spark_'+endpoint+'.json')).write_text(json.dumps(r.json(),ensure_ascii=False,indent=2),encoding='utf-8')
        client.kc.execute('spark.stop()',silent=True)
        time.sleep(3)
finally:
    nbformat.write(nb,path)
exporter=HTMLExporter(template_name='lab')
exporter.embed_images=True
body,_=exporter.from_notebook_node(nb)
(ROOT/'artifacts/TP05_Anwar_Ezzirani_G4.html').write_text(body,encoding='utf-8')
print('Export HTML généré.',flush=True)
