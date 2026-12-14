from pathlib import Path
from uuid import uuid4
import json

ROOT = Path(__file__).resolve().parents[1]
cells=[]
def md(s): cells.append(dict(cell_type='markdown',id=uuid4().hex[:8],metadata={},source=s.strip()))
def code(s): cells.append(dict(cell_type='code',id=uuid4().hex[:8],metadata={},source=s.strip(),execution_count=None,outputs=[]))

md('''# TP05 — Spark Structured Streaming et Kafka
## Surveillance d'une flotte de camions
**Anwar Ezzirani · G4 · 5IIR · Data Science & AI**

Compte rendu et notebook exécuté. L'énoncé fourni porte le titre « TP6 » ; il est
classé dans `TP05/` conformément à l'organisation du dépôt. Toutes les étapes 0 à 4
sont traitées, avec les cinq messages exacts de l'énoncé et un test complémentaire
du watermark. Kafka, le connecteur Spark et les requêtes streaming sont réellement exécutés.
Les captures sont issues de Kafka UI et de Spark UI pendant cette exécution.
''')
md('''## Étape 0 — Environnement et messages
Le fichier `docker-compose.yml` fournit Kafka 3.9 en mode KRaft, les deux topics à une
partition, Kafka UI et Jupyter/Spark 4. Le projet est isolé des autres applications.

```bash
docker compose up -d
docker compose exec kafka /opt/kafka/bin/kafka-console-producer.sh --topic camions-bruts --bootstrap-server kafka:9092
```

Pour cette livraison, les ports libres choisis sont : Jupyter `http://localhost:8891`
(token `bigdata`), Kafka UI `http://localhost:8085`, Spark UI `http://localhost:4046`.
À l'intérieur du réseau Docker, l'adresse du broker reste `kafka:9092`.
Le notebook automatise les envois par le client Java Kafka, équivalent au producteur
console, pour synchroniser les tests et enregistrer les offsets obtenus.
''')
code('''import os, sys, json, time, platform, csv
from pathlib import Path
from uuid import uuid4
from datetime import datetime
from IPython.display import display, Image, Markdown

ROOT = Path.cwd()
ART, CAP, RESULT = ROOT/"artifacts", ROOT/"artifacts/captures", ROOT/"results"
for dossier in (ART,CAP,RESULT):
    dossier.mkdir(parents=True,exist_ok=True)
SPARK_HOME = os.environ.get("SPARK_HOME")
if SPARK_HOME:
    base = Path(SPARK_HOME)/"python"
    for chemin in [base,*base.glob("lib/py4j-*-src.zip")]:
        sys.path.insert(0,str(chemin))
    os.environ.setdefault("PYSPARK_PYTHON",sys.executable)
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

spark = (SparkSession.builder.master("local[4]").appName("TP-Camions-Simple")
    .config("spark.jars.packages","org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0")
    .config("spark.sql.shuffle.partitions","3").config("spark.sql.session.timeZone","UTC")
    .config("spark.ui.port","4040").getOrCreate())
spark.sparkContext.setLogLevel("OFF")
sc = spark.sparkContext
BROKER = "kafka:9092"
RUN = uuid4().hex[:12]
CP = ROOT/"checkpoints"/RUN
CP.mkdir(parents=True,exist_ok=True)
messages = json.loads((ROOT/"data/messages_test.json").read_text(encoding="utf-8"))
RESULTATS, ENVOIS = {}, []
print("Spark :",spark.version,"| Python :",platform.python_version(),"| Java :",sc._jvm.java.lang.System.getProperty("java.version"))
print("Application :",sc.appName,"| Master :",sc.master,"| Shuffle :",spark.conf.get("spark.sql.shuffle.partitions"))
print("Exécution UTC :",datetime.now().astimezone().isoformat())
print("Run :",RUN,"| Broker :",BROKER)
for numero,message in enumerate(messages,1):
    print("M"+str(numero),json.dumps(message,ensure_ascii=False))
assert spark.version=="4.0.0" and len(messages)==5
''')
md('''### Outils de test et traçabilité
Les envois sont acquittés par Kafka (`acks=all`) avant de poursuivre. `processAllAvailable`
attend que chaque requête ait traité les offsets disponibles ; il remplace l'attente
arbitraire de trois secondes de l'énoncé. Un checkpoint neuf est utilisé pour chaque
requête de chaque exécution, car `startingOffsets` ne s'applique qu'à une nouvelle requête.
Le décalage de départ du topic d'alertes permet aussi de distinguer ce run d'un précédent.
''')
code('''jvm = sc._jvm
proprietes = jvm.java.util.Properties()
for cle,valeur in {"bootstrap.servers":BROKER,"key.serializer":"org.apache.kafka.common.serialization.StringSerializer",
                  "value.serializer":"org.apache.kafka.common.serialization.StringSerializer","acks":"all"}.items():
    proprietes.setProperty(cle,valeur)
producteur = jvm.org.apache.kafka.clients.producer.KafkaProducer(proprietes)
def envoyer(liste,phase):
    for message in liste:
        record = jvm.org.apache.kafka.clients.producer.ProducerRecord(
            "camions-bruts",message["camion_id"],json.dumps(message,ensure_ascii=False))
        meta = producteur.send(record).get(30,jvm.java.util.concurrent.TimeUnit.SECONDS)
        ENVOIS.append({"phase":phase,"offset":int(meta.offset()),"partition":int(meta.partition()),"message":message})
        print(f"Kafka confirmé : {phase}, clé={message['camion_id']}, partition={meta.partition()}, offset={meta.offset()}")
    producteur.flush()

def source_kafka(topic,stream=True):
    lecteur = spark.readStream if stream else spark.read
    return (lecteur.format("kafka").option("kafka.bootstrap.servers",BROKER)
            .option("subscribe",topic))
def synchroniser(*requetes):
    for q in requetes:
        q.processAllAvailable()
        if q.exception() is not None:
            raise RuntimeError(str(q.exception()))
def capture_attendre(phase):
    if os.environ.get("TP05_CAPTURE")=="1":
        (ART/(phase+"_request.json")).write_text(json.dumps({"application":sc.applicationId,
            "debut_alertes":DEBUT_ALERTES,
            "queries":[{"id":str(q.id),"runId":str(q.runId),"name":q.name} for q in spark.streams.active]}),encoding="utf-8")
        limite = time.monotonic()+180
        while not (ART/(phase+"_done.json")).exists():
            if time.monotonic()>limite:
                raise TimeoutError("Capture non reçue : "+phase)
            time.sleep(1)

alertes_avant = source_kafka("camions-alertes",False).option("startingOffsets","earliest").load()
dernier = alertes_avant.agg(F.max("offset")).first()[0]
DEBUT_ALERTES = 0 if dernier is None else int(dernier)+1
def lire_alertes():
    debut = json.dumps({"camions-alertes":{"0":DEBUT_ALERTES}})
    return (source_kafka("camions-alertes",False).option("startingOffsets",debut).load()
        .select(F.col("key").cast("string").alias("key"),F.col("value").cast("string").alias("value"),"offset"))
print("Premier offset d'alertes de ce run :",DEBUT_ALERTES)
# Test explicite de startingOffsets=latest : un message existe AVANT q1.
envoyer([messages[0]],"avant_q1")
''')
md('''## Étape 1 — Connexion à Kafka
Les deux TODO sont complétés par `kafka:9092` et `camions-bruts`. Le DataFrame reste
streaming et contient notamment les champs binaires `key` et `value`, la partition
et l'offset. La configuration de la source ne consomme pas encore les messages.
''')
code('''df_brut = (source_kafka("camions-bruts").option("startingOffsets","latest").load())
print("Connexion configurée avec succès ! | isStreaming :",df_brut.isStreaming)
df_brut.printSchema()
assert df_brut.isStreaming
''')
md('''### Étape 1.2 — Décodage JSON et table mémoire
Le schéma explicite transforme `value` en colonnes typées. La requête `q1` écrit
les nouveaux messages dans la table de débogage `vue_camions`. La sink mémoire est
volatile et destinée aux petits tests, elle n'est pas un stockage de production.
La première synchronisation initialise les offsets avant de publier M1 et M2.
''')
code('''schema = StructType([StructField("camion_id",StringType()),StructField("chauffeur",StringType()),
    StructField("vitesse",DoubleType()),StructField("temperature_moteur",DoubleType()),StructField("ts",StringType())])
df_camions = (df_brut.select(F.from_json(F.col("value").cast("string"),schema).alias("data")).select("data.*"))
df_camions.printSchema()
q1 = (df_camions.writeStream.format("memory").queryName("vue_camions").outputMode("append")
      .option("checkpointLocation",str(CP/"camions")).trigger(processingTime="1 second").start())
synchroniser(q1)
assert spark.table("vue_camions").count()==0
envoyer(messages[:2],"test_lecture_M1_M2")
synchroniser(q1)
spark.sql("SELECT * FROM vue_camions ORDER BY ts").show(truncate=False)
assert spark.table("vue_camions").count()==2
RESULTATS["lecture_initiale"] = [r.asDict() for r in spark.table("vue_camions").orderBy("ts").collect()]
''')
md('''### Réponse à la question sur `startingOffsets`
M1 envoyé avant `q1.start()` n'apparaît pas : `latest` ignore les messages déjà
présents lors de l'initialisation de cette nouvelle requête. Les deux lignes visibles
sont les deux nouveaux envois M1 et M2, pas une lecture de l'historique. Une reprise
avec un checkpoint existant utiliserait les offsets du checkpoint, indépendamment de `latest`.
''')
md('''## Étape 2 — Détection et publication des alertes
Le filtre utilise **OU** : vitesse strictement supérieure à 120 km/h ou température
strictement supérieure à 105 °C. Un message dont les deux seuils sont dépassés ne
produit toujours qu'une ligne. La clé Kafka est l'identifiant du camion et la valeur
est le JSON complet. La requête d'alertes a son propre nom et son propre checkpoint.
''')
code('''df_alertes = df_camions.filter((F.col("vitesse")>120.0)|(F.col("temperature_moteur")>105.0))
df_alertes_kafka = df_alertes.select(F.col("camion_id").alias("key"),F.to_json(F.struct("*")).alias("value"))
q2 = (df_alertes_kafka.writeStream.format("kafka").queryName("q2_alertes")
      .option("kafka.bootstrap.servers",BROKER).option("topic","camions-alertes")
      .option("checkpointLocation",str(CP/"alertes")).trigger(processingTime="1 second").start())
synchroniser(q2)
envoyer(messages[2:4],"test_alertes_M3_M4")
synchroniser(q1,q2)
alertes_etape2 = lire_alertes().orderBy("offset").collect()
for r in alertes_etape2:
    print("Clé :",r.key,"| JSON :",r.value,"| offset :",r.offset)
assert len(alertes_etape2)==2
assert all(r.key=="C-207" for r in alertes_etape2)
assert [json.loads(r.value) for r in alertes_etape2]==messages[2:4]
RESULTATS["alertes_etape2"] = [r.asDict() for r in alertes_etape2]
(RESULT/"alertes_etape2.json").write_text(json.dumps(RESULTATS["alertes_etape2"],ensure_ascii=False,indent=2),encoding="utf-8")
capture_attendre("alertes")
''')
md('''**Résultat.** Deux alertes sont effectivement relues depuis Kafka : M3 (125 km/h)
et M4 (108,5 °C), toutes deux de clé `C-207`. Ce contrôle porte sur le topic de sortie,
pas seulement sur un filtre calculé dans un DataFrame statique.
''')
md('''## Étape 3 — Moyennes par fenêtre de cinq minutes
`ts` devient un timestamp ; le watermark est basé sur le temps d'événement,
pas l'heure actuelle du système. La fenêtre est semi-ouverte : début inclus, fin exclue.
Le groupement utilise aussi `camion_id`, pour ne pas mélanger les camions.
`complete` réécrit l'ensemble du tableau agrégé à chaque micro-batch.
''')
code('''df_temps = (df_camions.withColumn("ts",F.to_timestamp("ts")).withWatermark("ts","10 minutes"))
df_stats = (df_temps.groupBy(F.window("ts","5 minutes"),"camion_id")
    .agg(F.avg("vitesse").alias("vitesse_moy"),F.max("temperature_moteur").alias("temp_max")))
q3 = (df_stats.writeStream.format("memory").queryName("vue_stats").outputMode("complete")
      .option("checkpointLocation",str(CP/"stats_complete")).trigger(processingTime="1 second").start())
# Requête de contrôle complémentaire pour expliquer le watermark en mode append.
q4 = (df_stats.writeStream.format("memory").queryName("vue_stats_append").outputMode("append")
      .option("checkpointLocation",str(CP/"stats_append")).trigger(processingTime="1 second").start())
synchroniser(q3,q4)
envoyer(messages,"test_statistiques_M1_a_M5")
synchroniser(q1,q2,q3,q4)
stats = spark.sql("""SELECT window.start AS debut, window.end AS fin, camion_id,
    vitesse_moy,temp_max FROM vue_stats ORDER BY debut,camion_id""")
stats.show(truncate=False)
stats_initiales = stats.collect()
assert len(stats_initiales)==4
c102 = [r for r in stats_initiales if r.camion_id=="C-102" and r.debut.minute==30][0]
assert c102.vitesse_moy==90.0 and c102.temp_max==95.0
RESULTATS["statistiques_5_messages"] = [r.asDict() for r in stats_initiales]
with (RESULT/"statistiques_5_messages.csv").open("w",encoding="utf-8",newline="") as f:
    writer=csv.writer(f)
    writer.writerow(stats.columns)
    writer.writerows([list(r) for r in stats_initiales])
print("Watermark complete :",q3.lastProgress.get("eventTime",{}))
print("Watermark append :",q4.lastProgress.get("eventTime",{}))
''')
md('''### Résultats et effet des renvois
Pour `C-102`, M1 et M2 donnent 90 km/h et un maximum de 95 °C dans [08:30, 08:35[.
Les autres lignes sont C-207 à 08:30 (125 km/h, 98 °C), C-207 à 08:35
(80 km/h, 108,5 °C) et C-102 à 08:50 (70 km/h, 90 °C).

Les cinq messages sont renvoyés **après le démarrage de q3**, comme demandé.
`q1` voit donc neuf nouveaux messages à ce stade ; `q2`, restée active, publie à
nouveau M3 et M4. Son topic contient quatre nouvelles alertes au total, dont deux
copies dues explicitement au scénario de test. Ce ne sont pas quatre pannes différentes.
La sink Kafka fournit une garantie au moins une fois, pas une déduplication métier.
''')
code('''alertes_fin = lire_alertes().orderBy("offset").collect()
print("Lignes de vue_camions avant le test tardif :",spark.table("vue_camions").count())
print("Alertes du run après renvoi :",len(alertes_fin))
assert spark.table("vue_camions").count()==9 and len(alertes_fin)==4
assert [json.loads(r.value) for r in alertes_fin]==messages[2:4]+messages[2:4]
RESULTATS["alertes_apres_renvoi"] = [r.asDict() for r in alertes_fin]
''')
md('''## Étape 4 — Questions de synthèse
### Question 1 — Requêtes distinctes et checkpoints dédiés
1. `q2` et `q3` désignent deux traitements indépendants : l'un publie les alertes, l'autre maintient les agrégats.
2. Leurs noms de requêtes facilitent le suivi, tandis que chaque checkpoint contient ses propres offsets, commits et éventuels états de fenêtre.
3. Il faut donc des répertoires de checkpoint distincts et durables pour reprendre correctement chaque traitement ; les simples noms de variables Python ne suffisent pas à isoler les états.

### Question 2 — Un événement de 08:00 arrive après 08:50
1. Le watermark se déduit du maximum des timestamps déjà observés moins dix minutes, soit environ 08:40 ici, et non d'une attente de dix minutes en temps réel.
2. En mode append ou update, l'événement de 08:00 arrive après la clôture de sa fenêtre et peut être écarté ; le contrôle append ci-dessous vérifie son rejet effectif.
3. Le mode **complete demandé dans l'énoncé conserve les anciens agrégats** : il ne faut pas affirmer qu'il élimine ces fenêtres comme append ; nous testons les deux modes pour rendre cette différence visible.

Cette distinction est décrite dans la [documentation officielle Spark 4.0.0](https://spark.apache.org/docs/4.0.0/streaming/apis-on-dataframes-and-datasets.html#output-modes).
''')
code('''# Message supplémentaire uniquement destiné au test de retard, hors des cinq messages du TP.
retard = {"camion_id":"C-RETARD","chauffeur":"Test","vitesse":10.0,
          "temperature_moteur":75.0,"ts":"2026-11-13T08:00:00"}
append_avant = spark.table("vue_stats_append").count()
watermark_avant = q4.lastProgress.get("eventTime",{}).get("watermark")
print("Watermark avant arrivée tardive :",watermark_avant)
assert watermark_avant is not None and "08:40:00" in watermark_avant
envoyer([retard],"controle_retard_08h00")
synchroniser(q1,q2,q3,q4)
complet_retard = spark.sql("SELECT * FROM vue_stats WHERE camion_id='C-RETARD'").count()
append_retard = spark.sql("SELECT * FROM vue_stats_append WHERE camion_id='C-RETARD'").count()
rejets = sum(s.get("numRowsDroppedByWatermark",0) for p in q4.recentProgress for s in p.get("stateOperators",[]))
print("Lignes C-RETARD en complete :",complet_retard)
print("Lignes C-RETARD en append :",append_retard)
print("Lignes rejetées par le watermark (progress append) :",rejets)
assert complet_retard==1 and append_retard==0 and rejets>=1
assert spark.table("vue_stats_append").count()==append_avant
assert spark.table("vue_camions").count()==10
RESULTATS["watermark"] = {"avant_retard":watermark_avant,"retard_visible_complete":complet_retard,
    "retard_visible_append":append_retard,"rejets_append":rejets,"fenetres_finalisees_append":append_avant}
for nom,q in [("q1",q1),("q2",q2),("q3",q3),("q4_append",q4)]:
    (ART/(nom+"_progress.json")).write_text(json.dumps(q.recentProgress,ensure_ascii=False,indent=2,default=str),encoding="utf-8")
q4.stop()
print("Requête de contrôle append arrêtée ; q1, q2 et q3 restent actives pour les captures.")
''')
md('''## Validation indépendante et résultats livrés
Une référence Python regroupe les cinq messages originaux par camion et par fenêtre
de cinq minutes, sans Spark. Elle compare les moyennes et maximums réellement obtenus.
Les contrôles précédents vérifient aussi les offsets, les messages effectivement relus
depuis Kafka, les deux alertes initiales et les conséquences du renvoi des messages.
''')
code('''from collections import defaultdict
reference=defaultdict(list)
for m in messages:
    instant=datetime.fromisoformat(m["ts"])
    debut=instant.replace(minute=(instant.minute//5)*5,second=0,microsecond=0)
    reference[(debut,m["camion_id"])].append(m)
attendus={(debut,camion):(sum(m["vitesse"] for m in vals)/len(vals),max(m["temperature_moteur"] for m in vals))
          for (debut,camion),vals in reference.items()}
obtenus={(r.debut,r.camion_id):(r.vitesse_moy,r.temp_max) for r in stats_initiales}
assert obtenus==attendus
for q in (q1,q2,q3):
    assert q.isActive and q.exception() is None
RESULTATS["validation"]="Toutes les assertions et la référence Python indépendante ont réussi."
RESULTATS["envois"] = ENVOIS
RESULTATS["environnement"] = {"spark":spark.version,"python":platform.python_version(),
    "application":sc.appName,"run":RUN,"timezone":spark.conf.get("spark.sql.session.timeZone")}
(RESULT/"validation.json").write_text(json.dumps(RESULTATS,ensure_ascii=False,indent=2,default=str),encoding="utf-8")
print("VALIDATION : toutes les vérifications ont réussi.")
print("Étape 1 : 2 lignes ; étape 2 : 2 alertes C-207 ; étape 3 : 4 fenêtres, moyenne C-102 = 90 km/h.")
print("Après renvoi : 4 alertes. Le test tardif distingue complete et append.")
''')
md('''## Captures réelles
La capture Kafka UI est prise juste après l'étape 2, avec les deux alertes initiales.
Les captures Spark UI sont prises après les tests de statistiques et de retard, avant
l'arrêt propre des trois requêtes principales. Les instantanés CSV et JSON livrés
conservent séparément les résultats de chaque phase.
''')
code('''capture_attendre("final")
for fichier,legende in [("kafka_alertes.png","Kafka UI — deux alertes initiales de clé C-207"),
                       ("spark_streaming.png","Spark UI — requêtes Structured Streaming"),
                       ("spark_stages.png","Spark UI — stages réellement exécutés")]:
    p=CAP/fichier
    if p.exists():
        display(Markdown("**"+legende+"**"))
        display(Image(filename=str(p),width=1100))
    else:
        print("Capture conservée dans les sorties de livraison :",fichier)
''')
md('''## Fin du TP — Arrêt propre
On arrête les requêtes, puis le producteur Kafka. Les tables mémoire peuvent encore
être consultables dans cette session, mais elles ne reçoivent plus de nouveaux messages.
Le notebook vérifie qu'aucune requête ne reste active après la clôture.
''')
code('''q1.stop()
q2.stop()
q3.stop()
producteur.close()
print("q1 active :",q1.isActive,"| q2 active :",q2.isActive,"| q3 active :",q3.isActive)
print("Requêtes encore actives :",len(spark.streams.active))
assert not q1.isActive and not q2.isActive and not q3.isActive
assert len(spark.streams.active)==0
RESULTATS["arret_propre"] = True
(RESULT/"validation.json").write_text(json.dumps(RESULTATS,ensure_ascii=False,indent=2,default=str),encoding="utf-8")
''')
md('''## Références et reproduction
- Énoncé : `TP_Spark_Kafka_Version_Simplifiee.docx` (titre interne : TP6).
- [Spark 4.0.0 — Structured Streaming](https://spark.apache.org/docs/4.0.0/streaming/apis-on-dataframes-and-datasets.html).
- [Spark 4.0.0 — intégration Kafka](https://spark.apache.org/docs/4.0.0/streaming/structured-streaming-kafka-integration.html).

Démarrer les services avec `docker compose up -d`, ouvrir Jupyter sur le port 8891
et exécuter le notebook depuis un noyau neuf. Le premier démarrage télécharge le
connecteur Kafka et ses dépendances Maven. Les checkpoints de chaque run sont distincts.
Les cinq messages de test sont dans `data/messages_test.json`. Les résultats de référence
des phases du TP sont archivés dans `results/`. Les captures intégrées correspondent
à la livraison et leur renouvellement nécessite `scripts/capture_tp05.py` sur l'hôte.
''')
nb=dict(nbformat=4,nbformat_minor=5,cells=cells,metadata={
    'kernelspec':{'display_name':'Python 3 (ipykernel)','language':'python','name':'python3'},
    'language_info':{'name':'python'},'authors':[{'name':'Anwar Ezzirani'}],
    'title':'TP05 — Spark Structured Streaming et Kafka — Anwar Ezzirani — G4'})
(ROOT/'tp_streaming.ipynb').write_text(json.dumps(nb,ensure_ascii=False,indent=1),encoding='utf-8')
print('Notebook :',len(cells),'cellules,',sum(c['cell_type']=='code' for c in cells),'cellules de code.')
