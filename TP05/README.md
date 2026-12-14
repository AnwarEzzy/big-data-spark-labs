# TP05 — Spark Structured Streaming and Kafka

**Anwar Ezzirani — G4 — 5IIR Data Science & AI**

## Deliverables

- [Executed notebook](tp_streaming.ipynb): all assignment steps, saved outputs, answers, assertions, and embedded screenshots.
- [PDF report](Compte_rendu_TP05_Anwar_Ezzirani_G4.pdf): export of the completed notebook.
- [Assignment](TP_Spark_Kafka_Version_Simplifiee.docx): original instructions, titled **TP6** internally and organized here as **TP05**.
- [Docker Compose environment](docker-compose.yml): real Kafka, Kafka UI, and Spark/Jupyter services.
- [Five original test messages](data/messages_test.json).
- [Initial Kafka alerts](results/alertes_etape2.json), [window statistics](results/statistiques_5_messages.csv), and [validation results](results/validation.json).

The notebook and report are written in French. Kafka traffic and Structured Streaming execution are real; the input messages reproduce the assignment's truck telemetry.

## Results by test phase

| Test | Expected and checked result |
| --- | --- |
| A message published before starting a fresh `latest` query | Skipped by that query |
| Publish M1 and M2 after q1 starts | Two rows in `vue_camions` |
| Publish M3 and M4 after q2 starts | Two JSON alerts with key `C-207` in Kafka |
| Start q3, then resend M1–M5 | Four truck/window groups; C-102 averages 90 km/h in [08:30, 08:35) |
| Resend alerts while q2 remains active | Four alerts across the run: M3 and M4 were deliberately sent twice |
| Late 08:00 event after the watermark reaches 08:40 | Retained by the required complete-mode query; rejected by the additional append-mode control |
| End of notebook | q1, q2, q3, and the append control stopped; no active queries remain |

The watermark is based on event time, not wall-clock waiting. Complete mode preserves aggregation state. The report explains why a blanket claim that old events are dropped would be incorrect for the assignment's complete-mode query, and demonstrates the distinction using an extra append query.

Kafka output has at-least-once delivery semantics. Deliberate resends in the test are recorded separately from the two initial alerts; they are not presented as four distinct incidents.

## Run

```bash
docker compose up -d
```

| Service | Local address |
| --- | --- |
| JupyterLab | http://localhost:8891 — token `bigdata` |
| Kafka UI | http://localhost:8085 |
| Spark UI, while Spark is running | http://localhost:4046 |
| Kafka bootstrap address inside Docker | `kafka:9092` |

Open `tp_streaming.ipynb` in JupyterLab and run all cells from a fresh kernel. The first Spark launch resolves the Kafka connector from Maven Central. The notebook produces the test messages itself, so do not also publish them manually during the automated run.

For manual publishing, use a separate terminal:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-producer.sh --topic camions-bruts --bootstrap-server kafka:9092
```

Each run uses separate checkpoint directories and records its Kafka output offset range. The memory sinks are for small demonstrations and are not production storage.

## Regenerate screenshots and PDF

For the coordinated execution used for this delivery, start the capture script on the host, then execute the notebook inside Docker:

```bash
python scripts/capture_tp05.py
# In a second terminal:
docker compose exec -T spark python scripts/execute_tp05.py
# After execution:
python scripts/export_pdf.py
```

Host screenshots and PDF export require Python with Playwright 1.56.0 and its Chromium browser (`python -m playwright install chromium`). The notebook's existing outputs already contain its screenshots. Local checkpoints and intermediate execution evidence are excluded from Git.

## Versions and references

- Apache Spark 4.0.0 and Kafka connector `spark-sql-kafka-0-10_2.13:4.0.0`.
- Apache Kafka 3.9.0 in single-node KRaft mode; Kafka UI 0.7.2.
- Python 3.13.5 and Java 17 in `quay.io/jupyter/pyspark-notebook:spark-4.0.0`.
- [Spark Structured Streaming: output modes and watermark behavior](https://spark.apache.org/docs/4.0.0/streaming/apis-on-dataframes-and-datasets.html#output-modes).
- [Spark Kafka integration: offsets and delivery guarantees](https://spark.apache.org/docs/4.0.0/streaming/structured-streaming-kafka-integration.html).
