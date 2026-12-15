# Analisis Pola Keterlambatan dan Efisiensi Operasional Penerbangan

Proyek Ujian Akhir Semester (UAS) Analisis Big Data yang menerapkan Hadoop, Apache Spark, Kafka, dan Cassandra untuk menganalisis keterlambatan serta pembatalan penerbangan di Amerika Serikat pada tahun 2015.

**Kelompok 3 — Kelas 2023 E**  
Program Studi Sains Data, Universitas Negeri Surabaya

## Anggota Kelompok

- Layyinatul Qolbiyah
- Ikhrima Atusifah
- Yulia Eka Restania

## 1. Tujuan dan Pertanyaan Bisnis

Proyek ini membangun pipeline pemrosesan big data dari penyimpanan data mentah, MapReduce, pembersihan dan analisis menggunakan Spark, hingga visualisasi. Jalur tambahan menggunakan Kafka dan Spark Structured Streaming untuk memproses ulang event historis serta Cassandra untuk menyimpan hasil agregasi.

1. Bagaimana perbandingan tingkat keterlambatan keberangkatan antarmaskapai?
2. Pada hari dan jam keberangkatan terjadwal apa risiko keterlambatan paling tinggi?
3. Komponen penyebab apa yang menyumbang durasi keterlambatan kedatangan tercatat terbesar?
4. Rute berkode IATA mana yang memiliki tingkat keterlambatan keberangkatan tertinggi?
5. Bagaimana tren bulanan keterlambatan dan pembatalan, serta alasan pembatalan yang paling dominan?

## 2. Dataset

Dataset: [2015 Flight Delays and Cancellations](https://www.kaggle.com/datasets/usdot/flight-delays) — U.S. Department of Transportation, Bureau of Transportation Statistics (Kaggle).

Periode data: 2015. Lisensi: CC0: Public Domain.

| File | Jumlah baris | Kolom | Ukuran (MB) |
| --- | ---: | ---: | ---: |
| `flights.csv` | 5.819.079 | 31 | 592,406591 |
| `airlines.csv` | 14 | 2 | 0,000359 |
| `airports.csv` | 322 | 7 | 0,023867 |

Ukuran menggunakan satuan desimal (1 MB = 1.000.000 byte). Dataset mentah tidak disertakan dalam repository; unduh dari tautan sumber, lalu tempatkan ketiga file CSV di direktori `data/`.

Keterlambatan keberangkatan didefinisikan sebagai selisih waktu minimal 15 menit pada penerbangan tidak batal dengan nilai keterlambatan tercatat. Tingkat pembatalan dihitung terhadap seluruh penerbangan terjadwal dalam data bersih. Delay negatif dipertahankan karena menunjukkan keberangkatan atau kedatangan lebih awal. Analisis rute terbatas pada kode IATA dengan minimal 500 keberangkatan yang memenuhi kriteria.

## 3. Arsitektur dan Teknologi

```mermaid
flowchart TD
    A[Dataset historis 2015] --> B[HDFS: data mentah]
    B --> C[YARN: Hadoop MapReduce]
    C --> E[HDFS: hasil MapReduce]
    B --> D[Spark standalone: cleaning]
    D --> F[HDFS: data bersih Parquet]
    F --> G[Spark DataFrame dan SQL]
    G --> H[HDFS: hasil analisis Parquet dan CSV]
    H --> I[Visualisasi Python]
    E --> Q[Ekspor hasil MapReduce]
    H --> J[Spark: penyimpanan batch]
    J --> K[Cassandra: airline_batch]
    A --> L[100.000 event JSON Lines]
    L --> M[Kafka]
    M --> N[Spark Structured Streaming]
    N --> O[HDFS: checkpoint]
    N --> P[Cassandra: airline_hourly]
```

| Teknologi | Fungsi |
| --- | --- |
| Docker Compose | Mengelola layanan, jaringan, dan volume penyimpanan |
| Hadoop 3.4.2 | HDFS untuk penyimpanan; YARN untuk menjalankan MapReduce |
| Apache Spark 3.5.9 | Pembersihan, analisis DataFrame dan SQL, serta streaming |
| Apache Kafka 3.9.1 | Pengiriman event historis secara bertahap |
| Apache Cassandra 5.0 | Penyimpanan agregasi batch dan streaming |
| Python dan Matplotlib | Pembuatan grafik hasil analisis |

Spark berjalan dalam mode standalone, bukan di YARN. Klaster lokal menggunakan satu DataNode dan satu Spark Worker. HDFS, Kafka, dan Cassandra menggunakan volume persisten. Kafka dan Cassandra diaktifkan melalui profil `bonus`.

## 4. Struktur Repository

```text
.
├── cassandra/
│   └── schema.cql
├── data/
├── jobs/
│   ├── common.py
│   ├── 01_check_spark.py
│   ├── 02_pembersihan.py
│   ├── 03_analisis_batch.py
│   ├── 04_cassandra_batch.py
│   └── 05_streaming.py
├── mapreduce/
│   ├── mapper.py
│   └── reducer.py
├── output/
├── scripts/
│   ├── profile_data.py
│   ├── ingest.sh
│   ├── mapreduce.sh
│   ├── spark_submit.sh
│   ├── export.sh
│   ├── visualisasi.py
│   ├── make_events.py
│   └── replay.sh
├── tests/
├── config
├── Dockerfile.hadoop
├── docker-compose.yml
├── requirements.txt
└── README.md
```

## 5. Panduan Menjalankan Proyek

Gunakan Linux atau Ubuntu melalui WSL 2 dengan Docker Desktop aktif. Siapkan Docker Compose, Python 3, pip, dan venv. Koneksi internet diperlukan untuk mengambil image dan konektor Spark pada penggunaan awal. Untuk perangkat dengan RAM terbatas, jalankan layanan secara bertahap seperti di bawah ini. Jalankan seluruh perintah dari direktori repository.

### 5.1 Persiapan Data dan Konfigurasi

Unduh dataset dan letakkan `flights.csv`, `airlines.csv`, serta `airports.csv` di `data/`.

```bash
docker --version
docker compose version
docker compose config -q
python3 scripts/profile_data.py
```

Profil dataset disimpan di `output/dataset_profile.json`. Pengujian fungsi lokal dapat dijalankan dengan `python3 -m unittest discover -s tests -v`.

### 5.2 Hadoop, HDFS, dan YARN

```bash
docker compose build namenode
docker compose up -d namenode datanode resourcemanager nodemanager
docker compose ps -a
docker compose exec namenode hdfs dfsadmin -report
docker compose exec resourcemanager yarn node -list
```

Pastikan satu DataNode dan satu NodeManager aktif. Uji MapReduce dengan contoh Pi:

```bash
docker compose exec resourcemanager yarn jar /opt/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.4.2.jar pi 10 15
```

Masukkan dataset ke HDFS:

```bash
docker compose exec namenode bash /opt/scripts/ingest.sh
docker compose exec namenode hdfs dfs -ls -h /user/hadoop/raw
```

### 5.3 MapReduce pada Dataset Penerbangan

```bash
docker compose exec resourcemanager bash /opt/scripts/mapreduce.sh
docker compose exec resourcemanager yarn application -list -appStates FINISHED
docker compose exec namenode hdfs dfs -ls /user/hadoop/output/mapreduce_airline
```

Mapper mengelompokkan data berdasarkan kode maskapai. Reducer menghitung jumlah penerbangan, pembatalan, keberangkatan yang memenuhi kriteria, persentase keterlambatan, dan rata-rata durasi keterlambatan. Hasil disimpan di `/user/hadoop/output/mapreduce_airline` dalam format teks TSV.

### 5.4 Apache Spark: Pembersihan dan Analisis Batch

Hentikan YARN setelah MapReduce selesai untuk menghemat RAM. HDFS harus tetap aktif.

```bash
docker compose stop resourcemanager nodemanager
docker compose up -d spark-master spark-worker
docker compose exec spark-master bash /opt/scripts/spark_submit.sh /opt/jobs/01_check_spark.py
docker compose exec spark-master bash /opt/scripts/spark_submit.sh /opt/jobs/02_pembersihan.py
docker compose exec spark-master bash /opt/scripts/spark_submit.sh /opt/jobs/03_analisis_batch.py
```

Data bersih disimpan sebagai Parquet di `/user/hadoop/clean/flights`. Hasil analisis disimpan dalam format Parquet dan CSV ringkasan di `/user/hadoop/output`.

```bash
docker compose exec namenode hdfs dfs -ls /user/hadoop/clean/flights
docker compose exec namenode hdfs dfs -ls /user/hadoop/output
```

### 5.5 Ekspor dan Visualisasi

```bash
docker compose exec namenode bash /opt/scripts/export.sh
docker compose cp namenode:/tmp/flight-export ./output/
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python scripts/visualisasi.py
deactivate
```

CSV ekspor tersedia di `output/flight-export/` dan enam grafik PNG di `output/figures/`. Jika pembuatan venv gagal, instal paket `python3-venv` yang sesuai dengan versi Python pada Ubuntu.

### 5.6 Penyimpanan Batch pada Cassandra

```bash
docker compose --profile bonus up -d cassandra
docker compose exec cassandra nodetool status
```

Setelah status Cassandra `UN`, jalankan:

```bash
docker compose exec cassandra cqlsh -f /schema/schema.cql
docker compose exec spark-master bash /opt/scripts/spark_submit.sh --packages com.datastax.spark:spark-cassandra-connector_2.12:3.5.1 --conf spark.cassandra.connection.host=cassandra /opt/jobs/04_cassandra_batch.py
docker compose exec cassandra cqlsh -e "SELECT * FROM uas_flight.airline_batch LIMIT 20;"
```

Tabel `airline_batch` menyimpan satu ringkasan per maskapai. Pada pengujian kelompok terdapat 14 baris hasil agregasi maskapai.

### 5.7 Kafka dan Spark Structured Streaming

Streaming menggunakan 100.000 event asli dari dataset historis, bukan data penerbangan aktual. Setiap event JSON Lines terdiri atas tujuh field. Agregasi dilakukan dalam jendela satu jam per maskapai, dengan checkpoint pada HDFS.

Siapkan event dan topik Kafka baru:

```bash
python3 scripts/make_events.py --n 100000
wc -l data/events.jsonl
docker compose --profile bonus up -d kafka cassandra
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic flights-2015 --partitions 3 --replication-factor 1
docker compose exec cassandra cqlsh -f /schema/schema.cql
```

Pastikan Kafka siap dan Cassandra berstatus `UN`. Untuk percobaan pertama, topik, checkpoint, dan tabel streaming harus belum berisi data percobaan lama.

**Terminal 1 — Jalankan Spark Structured Streaming:**

```bash
docker compose exec spark-master bash /opt/scripts/spark_submit.sh --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9,com.datastax.spark:spark-cassandra-connector_2.12:3.5.1 --conf spark.cassandra.connection.host=cassandra /opt/jobs/05_streaming.py --topic flights-2015 --run-id demo1
```

**Terminal 2 — Kirim event setelah query aktif:**

```bash
docker compose exec kafka bash /opt/scripts/replay.sh flights-2015
```

Validasi hasil setelah seluruh event selesai diproses:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic flights-2015 --time -1
docker compose exec cassandra cqlsh -e "SELECT * FROM uas_flight.airline_hourly LIMIT 20;"
docker compose exec cassandra cqlsh -e "SELECT SUM(scheduled) AS total_events FROM uas_flight.airline_hourly;"
```

Pada pengujian kelompok, total agregat `scheduled` mencapai 100.000, sesuai jumlah event yang dikirim. Hentikan query dengan `Ctrl+C` pada Terminal 1 setelah validasi selesai.

**Penting:** Jangan mengulang replay pada topik yang sama karena dapat menggandakan jumlah event. Untuk percobaan baru, gunakan topik dan `--run-id` baru, serta tabel streaming yang bersih (cadangkan hasil lama sebelum menghapusnya). Jangan menjalankan dua query ke tabel hasil yang sama secara bersamaan.

### 5.8 Antarmuka Pemantauan

| Layanan | Alamat lokal |
| --- | --- |
| HDFS NameNode | http://localhost:9870 |
| YARN ResourceManager | http://localhost:8088 |
| Spark Master | http://localhost:8080 |
| Spark Worker | http://localhost:8081 |
| Spark Application | http://localhost:4040 (saat job aktif) |

Untuk menghentikan layanan tanpa menghapus data:

```bash
docker compose --profile bonus stop
```

Hindari `docker compose down -v` jika volume data dan checkpoint masih dibutuhkan.

## 6. Hasil Analisis

Berdasarkan hasil ekspor Spark pada pengujian kelompok:

| Indikator | Hasil |
| --- | ---: |
| Jumlah penerbangan terjadwal | 5.819.079 |
| Keberangkatan yang memenuhi kriteria | 5.729.195 |
| Keberangkatan terlambat (≥15 menit) | 1.055.500 |
| Tingkat keterlambatan | 18,42% |
| Jumlah pembatalan | 89.884 |
| Tingkat pembatalan | 1,54% |
| Rata-rata durasi pada keberangkatan terlambat | 59,62 menit |

Temuan utama:

- Spirit Air Lines memiliki tingkat keterlambatan tertinggi (27,35%), sedangkan Hawaiian Airlines terendah (7,33%).
- Risiko keterlambatan tertinggi terjadi pada Kamis pukul 20.00 (30,61%) berdasarkan waktu lokal terjadwal.
- Pesawat datang terlambat menjadi komponen penyebab kedatangan terlambat terbesar berdasarkan total menit tercatat (39,84%).
- Rute San Juan (SJU)–Newark (EWR) memiliki tingkat keterlambatan tertinggi (37,27%) di antara rute yang memenuhi kriteria.
- Tingkat keterlambatan tertinggi terjadi pada Juni (23,57%), sedangkan pembatalan tertinggi terjadi pada Februari (4,78%). Cuaca menjadi alasan pembatalan dominan (54,35%).

### Visualisasi

Grafik berikut dihasilkan oleh `scripts/visualisasi.py`:

| Grafik | File keluaran |
| --- | --- |
| Performa keterlambatan per maskapai | `01_maskapai.png` |
| Risiko berdasarkan hari dan jam | `02_heatmap_waktu.png` |
| Komponen penyebab keterlambatan kedatangan | `03_penyebab.png` |
| Rute dengan risiko tertinggi | `04_rute.png` |
| Tren bulanan keterlambatan dan pembatalan | `05_tren.png` |
| Alasan pembatalan | `06_pembatalan.png` |

Semua grafik tersedia di `output/figures/` setelah proses visualisasi dijalankan. Temuan bersifat deskriptif dan tidak membuktikan hubungan sebab-akibat. Dataset historis tidak mewakili kondisi penerbangan saat ini; simulasi streaming tidak menggunakan waktu penerbangan aktual secara real time. Efisiensi operasional dinilai melalui indikator keterlambatan dan pembatalan, bukan biaya finansial langsung.

## 7. Kendala Implementasi

| Kendala | Solusi pada pengujian kelompok |
| --- | --- |
| `apt-get` tidak tersedia pada image Hadoop | Menggunakan metode instalasi paket sesuai distribusi CentOS |
| Repositori `yum` CentOS 7 tidak dapat diakses | Menggunakan CentOS Vault 7.9.2009 dengan verifikasi GPG |
| NameNode gagal karena mount `/data` hanya-baca | Menggunakan mount `./data:/data` untuk NameNode |
| Keterbatasan RAM saat menjalankan banyak layanan | Menjalankan Hadoop, Spark, dan layanan tambahan secara bertahap |

Gunakan `docker compose ps -a` dan `docker compose logs --tail=100 <service>` untuk diagnosis. CentOS 7 sudah berakhir masa dukungannya; konfigurasi ini digunakan untuk praktikum, bukan produksi.

## 8. Dokumentasi dan Referensi

Proyek mengacu pada panduan UAS Analisis Big Data serta dokumentasi berikut:

- [Dataset 2015 Flight Delays and Cancellations](https://www.kaggle.com/datasets/usdot/flight-delays)
- [Apache Hadoop 3.4.2](https://hadoop.apache.org/docs/r3.4.2/)
- [PySpark 3.5.9](https://spark.apache.org/docs/3.5.9/api/python/index.html)
- [Apache Kafka 3.9](https://kafka.apache.org/39/)
- [Apache Cassandra — Data Modeling](https://cassandra.apache.org/doc/latest/cassandra/developing/data-modeling/intro.html)
- [Spark Cassandra Connector](https://github.com/apache/cassandra-spark-connector)
- [Docker Compose](https://docs.docker.com/compose/)
