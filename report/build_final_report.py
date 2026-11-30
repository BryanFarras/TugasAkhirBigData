#!/usr/bin/env python3
"""
report/build_final_report.py
Builds the complete Final Project Report across three synchronized formats:
  1. report/LAPORAN_AKHIR_TUGAS_AKHIR.md
  2. report/Laporan_Tugas_Akhir_Kelompok6.docx (and root copy) — 100% Times New Roman
  3. report/Laporan_Tugas_Akhir_Kelompok6.pdf  (and root copy) — Times-Roman A4 PDF (Bab V EMAS)
Embeds all 17 technical implementation & visualization screenshots mapped directly to rubric criteria.
"""

import os
import shutil
from PIL import Image as PILImage

from docx import Document
from docx.shared import Inches, Pt, RGBColor
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.enum.table import WD_TABLE_ALIGNMENT
from docx.oxml import OxmlElement, parse_xml
from docx.oxml.ns import nsdecls, qn

from reportlab.lib.pagesizes import A4
from reportlab.lib.units import cm
from reportlab.lib import colors
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.enums import TA_CENTER, TA_JUSTIFY, TA_LEFT
from reportlab.platypus import (
    SimpleDocTemplate, Paragraph, Spacer, Table, TableStyle,
    Image as RLImage, KeepTogether, PageBreak
)

REPORT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(REPORT_DIR)
SHOTS_DIR = os.path.join(REPORT_DIR, "shots")

MD_OUT = os.path.join(REPORT_DIR, "LAPORAN_AKHIR_TUGAS_AKHIR.md")
DOCX_OUT = os.path.join(REPORT_DIR, "Laporan_Tugas_Akhir_Kelompok6.docx")
DOCX_ROOT = os.path.join(PROJECT_ROOT, "Laporan_Tugas_Akhir_Kelompok6.docx")
PDF_OUT = os.path.join(REPORT_DIR, "Laporan_Tugas_Akhir_Kelompok6.pdf")
PDF_ROOT = os.path.join(PROJECT_ROOT, "Laporan_Tugas_Akhir_Kelompok6.pdf")

NAVY_HEX = "12394D"
LIGHT_HEX = "E9F1F4"
BORDER_HEX = "B8C7CE"

GROUP_MEMBERS = [
    ("Muhammad Bryan Farras", "2306230975"),
    ("Mirza Adi Raffiansyah", "2306210323"),
    ("Calvin Wirathama Katoroy", "2306242395"),
    ("Salim", "2306204604"),
]

# Structured report content shared across MD, DOCX, and PDF
SECTIONS = [
    {
        "kind": "chapter",
        "title": "ABSTRAK / ABSTRACT",
        "blocks": [
            ("h2", "Abstrak (Bahasa Indonesia)"),
            ("p", "Kebakaran hutan dan lahan (karhutla) di Indonesia merupakan ancaman bencana ekologis, kesehatan masyarakat, dan ekonomi tahunan yang masif, khususnya pada ekosistem rawa gambut tropis di Sumatera dan Kalimantan. Sistem pemantauan konvensional berbasis basis data relasional (RDBMS) mengalami kegagalan struktural akibat tingginya volume dan kecepatan aliran telemetri satelit (Volume & Velocity), keragaman struktur atribut geospasial (Variety), serta derau observasi termal akibat awan maupun pantulan permukaan air (Veracity). Tugas akhir ini merancang, mengimplementasikan, dan memvalidasi solusi Big Data End-to-End berbasis Arsitektur Lambda Hibrida. Sistem mengalirkan observasi satelit NASA FIRMS VIIRS resolusi 375 meter (100.000 rekaman aktual dan proyeksi 1.000.000 baris) melalui broker terdistribusi Apache Kafka pada topic hotspot-stream (3 partisi spasial). Pada Speed Layer, PySpark Structured Streaming menerapkan watermarking 10 menit, sliding window 10 menit, serta in-memory broadcast spatial join terhadap 239 sel grid wilayah tanpa network shuffle, lalu menulis hasil deteksi anomali darurat (confidence = 'high' dan FRP >= 20,0 MW) secara mikro-batch (1.361,9 rekaman/detik) ke Apache HBase menggunakan skema Reverse-Chronological Composite RowKey. Secara paralel pada Batch Layer, data dikonversi ke Columnar Parquet Data Lake berpartisi tanggal dengan kompresi Snappy yang mereduksi ukuran penyimpanan sebesar 77,48% (dari 11,08 MB CSV menjadi 2,50 MB Parquet) serta mengalkulasi Peatland Thermal Energy Accumulation Matrix. Data disajikan melalui REST API FastAPI berlatensi <5 ms menuju Streamlit GIS Command Center yang dilengkapi Early Warning Ticker, peta Folium multi-layer (OpenStreetMap, Heatmap, Marker Cluster, Choropleth 239 Grid), grafik Plotly, serta Modul Analisis Preskriptif alokasi helikopter water bombing BNPB dan regu darat Manggala Agni. Seluruh 52 skenario pengujian otomatis lulus 100% tanpa error fatal maupun kebocoran memori."),
            ("p_bold", "Kata Kunci: Karhutla, Big Data, Arsitektur Lambda, Apache Kafka, PySpark Structured Streaming, Apache HBase, Parquet Snappy, FastAPI, Streamlit GIS, Analisis Preskriptif."),
            ("h2", "Abstract (English)"),
            ("p_italic", "Forest and peatland fires (karhutla) in Indonesia pose recurring environmental, public health, and economic crises across Sumatra and Kalimantan. Conventional relational database management systems (RDBMS) suffer from write-lock contention, B-Tree index degradation, and storage inefficiency under high-velocity satellite telemetry streams. This capstone project engineers and validates an end-to-end Big Data system built upon a Hybrid Lambda Architecture. Active fire observations from NASA FIRMS VIIRS 375m sensors (100,000 actual records scalable to 1,000,000 rows) are streamed through a 3-partition Apache Kafka topic keyed by spatial grid ID. In the Speed Layer, PySpark Structured Streaming applies 10-minute watermarks and zero-shuffle in-memory broadcast spatial joins across 239 grid cells, persisting enriched anomalies (high confidence and FRP >= 20.0 MW) to Apache HBase at 1,361.9 records/sec using reverse-chronological composite RowKeys. Simultaneously, the Batch Layer constructs an acq_date-partitioned Snappy Parquet Data Lake achieving a 77.48% storage footprint reduction (11.08 MB to 2.50 MB) and computes cumulative peatland thermal energy matrices. An asynchronous FastAPI serving backend (<5 ms response latency) powers an interactive Streamlit & Folium GIS dashboard featuring real-time early warnings, multi-layer spatial mapping, cross-dimensional Plotly charts, and a prescriptive decision support module optimizing BNPB water-bombing helicopter and Manggala Agni ground crew deployments. Comprehensive validation across 52 automated test scenarios confirms 100% pass rate with zero fatal errors and zero memory leaks."),
        ],
    },
    {
        "kind": "chapter",
        "title": "BAB 1: PENDAHULUAN",
        "blocks": [
            ("h2", "1.1 Latar Belakang Masalah"),
            ("p", "Kebakaran hutan dan lahan (karhutla) di Indonesia, terutama yang terjadi di atas ekosistem lahan gambut dalam di Pulau Sumatera, Kalimantan, dan Papua Selatan, merupakan salah satu kontributor emisi gas rumah kaca dan polusi kabut asap lintas batas (transboundary haze) terbesar di Asia Tenggara. Berbeda dengan kebakaran hutan permukaan biasa, kebakaran lahan gambut merambat di bawah permukaan tanah (sub-surface smoldering fire) dengan pelepasan energi radiasi panas (Fire Radiative Power / FRP) yang sangat persisten dan sulit dipadamkan apabila tidak terdeteksi sejak jam-jam pertama."),
            ("p", "Pemantauan karhutla modern mengandalkan sensor satelit orbit polar Visible Infrared Imaging Radiometer Suite (VIIRS) beresolusi spasial 375 meter pada satelit Suomi-NPP dan NOAA-20 milik NASA/NOAA. Akan tetapi, instansi penanggulangan bencana seperti BNPB dan Manggala Agni KLHK menghadapi dua kendala utama pada arsitektur informasi konvensional: (1) jeda agregasi data (processing lag) yang mencapai 4 hingga 12 jam akibat pemrosesan tabel relasional monolitik, dan (2) penyajian informasi yang masih bersifat deskriptif pasif (sekadar daftar koordinat titik api) tanpa rekomendasi preskriptif terkait berapa unit helikopter water bombing dan regu pemadam darat yang harus dikerahkan ke sel wilayah paling kritis. Oleh sebab itu, dibutuhkan solusi Big Data End-to-End yang memadukan pemrosesan aliran real-time berlatensi rendah dan analitik historis kolumnar berskala besar."),
            ("h2", "1.2 Rumusan Masalah"),
            ("bullet", "Bagaimana merancang dan mengonfigurasi infrastruktur message ingestion terdistribusi berbasis Apache Kafka yang mampu menyerap ratusan event telemetri satelit per detik secara paralel tanpa kehilangan data (zero data loss)?"),
            ("bullet", "Bagaimana membangun pipeline stream processing menggunakan PySpark Structured Streaming dengan mekanisme watermarking dan in-memory broadcast spatial join untuk mendeteksi anomali titik api kritis secara real-time tanpa overhead pertukaran jaringan (zero network shuffle)?"),
            ("bullet", "Bagaimana mendesain strategi penyimpanan ganda (Apache HBase NoSQL untuk akses operasional terkini dan Apache Parquet terkompresi Snappy untuk analitik historis) agar menghemat ruang disk >75% sekaligus mempertahankan latensi kueri API di bawah 150 milidetik?"),
            ("bullet", "Bagaimana mentransformasikan hasil olahan Big Data menjadi dashboard geospasial interaktif dan model keputusan preskriptif untuk optimasi alokasi armada BNPB serta Satgas Manggala Agni?"),
            ("h2", "1.3 Tujuan dan Manfaat Proyek"),
            ("bullet", "Mewujudkan arsitektur Lambda Big Data hulu-ke-hilir yang terintegrasi penuh dalam kontainer Docker dan lingkungan Linux WSL2 (Apache Kafka, PySpark, Apache HBase, Apache Hive/Parquet, FastAPI, dan Streamlit GIS)."),
            ("bullet", "Memproses dataset riil telemetri titik api VIIRS Indonesia berskala 100.000 baris serta menguji skalabilitas arsitektur hingga proyeksi 1.000.000 rekaman."),
            ("bullet", "Menghasilkan sistem peringatan dini otomatis dan rekomendasi taktis penugasan sumber daya pemadaman kebakaran hutan berdasarkan indeks bahaya multi-kriteria."),
        ],
    },
    {
        "kind": "chapter",
        "title": "BAB 2: TINJAUAN PUSTAKA & TEKNOLOGI BIG DATA",
        "blocks": [
            ("h2", "2.1 Justifikasi Karakteristik Big Data (4V) pada Kasus Karhutla"),
            ("p", "Permasalahan pemantauan spatio-temporal karhutla nasional memenuhi seluruh dimensi karakteristik Big Data (4V) secara terukur dan tidak dapat dikategorikan sebagai small data:"),
            ("table", [
                ["Dimensi V", "Metrik Kuantitatif Proyek", "Implikasi Teknis terhadap Arsitektur"],
                ["Volume", "100.000 baris observasi aktual VIIRS (11,08 MB CSV; 18 atribut terperkaya) dengan pengujian skalabilitas hingga 1.000.000 baris (~112 MB mentah per siklus musim kemarau).", "Membutuhkan penyimpanan kolumnar terkompresi (Parquet Snappy) dan partisi direktori tanggal untuk menghindari full table scan."],
                ["Velocity", "Aliran telemetri satelit kontinu 50–500 pesan/detik (burst mode >1.000 pesan/detik) dengan target SLA deteksi anomali end-to-end < 3 detik.", "Membutuhkan message broker non-blocking (Apache Kafka) dan mesin mikro-batch terdistribusi (PySpark Structured Streaming)."],
                ["Variety", "Kombinasi payload JSON semi-terstruktur 14 kolom sensor termal, poligon indeks spasial 239 grid 1x1 derajat, batas administratif 29 provinsi, dan matriks luas gambut (hektare).", "Membutuhkan pengayaan skema dinamis melalui Broadcast Hash Join dan penyimpanan NoSQL multi-column-family (Apache HBase)."],
                ["Veracity", "Adanya anomali semu akibat pantulan awan kumulonimbus, suar gas migas (gas flaring), dan korupsi paket transmisi.", "Membutuhkan validasi skema ketat, karantina data korup, watermarking 10 menit, dan penyaringan confidence = 'high' & FRP >= 20 MW."],
            ], [2.8, 6.6, 7.6]),
            ("h2", "2.2 Mengapa Basis Data Relasional Tradisional (RDBMS) Tidak Efisien"),
            ("p", "Penggunaan RDBMS monolitik seperti MySQL atau PostgreSQL standar pada beban telemetri spasial berkecepatan tinggi mengalami tiga hambatan fundamental: (1) Lock Contention & ACID Overhead, di mana ratusan operasi INSERT per detik bersaing memperbarui pohon indeks B-Tree secara sinkron sehingga menimbulkan antrean I/O; (2) Range Scan Decay, di mana pencarian titik api terbaru per provinsi pada jutaan baris menuntut pemindaian halaman disk acak yang mahal; serta (3) Inefisiensi Penyimpanan Baris (Row-Oriented Storage), yang menyimpan nilai string provinsi berulang tanpa dictionary encoding sehingga memboroskan ruang penyimpanan hingga 4–5 kali lipat dibandingkan format kolumnar Apache Parquet."),
            ("h2", "2.3 Pemilihan dan Justifikasi Technology Stack"),
            ("table", [
                ["Lapisan Sistem", "Teknologi yang Dipilih", "Justifikasi Teknis Pemilihan Tools"],
                ["Data Ingestion", "Apache Kafka 3.x (Confluent 7.5)", "Mendukung partisi paralel berbasis kunci spasial (grid_id), zero-copy disk append, dan penahanan backlog saat komponen hilir mengalami restart."],
                ["Stream Processing", "PySpark Structured Streaming 4.2.0", "Menyediakan pemrosesan event-time dengan watermarking 10 menit, sliding window, serta in-memory broadcast join 239 sel grid tanpa shuffle jaringan."],
                ["Operational NoSQL", "Apache HBase 2.6 (Thrift RPC)", "Berbasis LSM-Tree (Log-Structured Merge-Tree) untuk throughput tulis acak tinggi (1.361,9 rec/s) dan pembacaan urutan waktu terbalik instan via RowKey leksikografis."],
                ["Analytical Storage", "Apache Parquet + Snappy & Hive 4.2", "Penyimpanan kolumnar terpartisi acq_date dengan dictionary encoding dan kompresi Snappy yang memangkas ukuran disk sebesar 77,48%."],
                ["Serving Backend", "FastAPI 0.162 + Uvicorn ASGI", "Framework REST API asinkron berkinerja tinggi dengan validasi kontrak Pydantic dan waktu respons terukur < 5 milidetik (melampaui SLA < 150 ms)."],
                ["Visualisasi & DSS", "Streamlit 1.65 + Folium + Plotly", "Menyajikan peta GIS multi-layer interaktif (Heatmap, Marker Cluster 375m, Choropleth Grid) dan tabel keputusan preskriptif BNPB secara real-time."],
            ], [3.4, 4.8, 8.8]),
        ],
    },
    {
        "kind": "chapter",
        "title": "BAB 3: METODOLOGI & PERANCANGAN ARSITEKTUR",
        "blocks": [
            ("h2", "3.1 Arsitektur Solusi: Hybrid Lambda Architecture"),
            ("p", "Sistem dirancang mengikuti paradigma Hybrid Lambda Architecture yang memisahkan jalur pemrosesan cepat (Speed Layer) untuk deteksi dini berlatensi sub-3 detik dan jalur pemrosesan analitik (Batch Layer) untuk agregasi historis akurat di atas seluruh populasi data 100.000 rekaman. Kedua jalur bermuara pada lapisan penyajian terpadu (FastAPI Serving Layer) yang melayani antarmuka geospasial Streamlit GIS Command Center."),
            ("shot", "architecture_lambda.png", "Gambar 3.1 Diagram Arsitektur Solusi Hybrid Lambda End-to-End Pemantauan Spatio-Temporal Karhutla Indonesia (Ingestion -> Hybrid Processing -> Dual Storage -> Serving & Prescriptive GIS).", 16.5),
            ("h2", "3.2 Perancangan Skema Data & Inovasi HBase Composite RowKey"),
            ("p", "Pada lapisan operasional Apache HBase, tabel hotspot dirancang memiliki tiga Column Family terpisah sesuai pola aksesnya: d (detection telemetry: latitude, longitude, bright_ti4, bright_ti5, frp, confidence, satellite, daynight), g (geographical grid: provinsi, pulau, tingkat_rawan, luas_gambut_ha), dan a (alert indicators: is_critical, alert_level). Untuk menjamin titik api paling baru selalu menempati urutan pertama tanpa perlu pengurutan ulang di memori aplikasi, digunakan skema Reverse-Chronological Composite RowKey:"),
            ("p_bold", "RowKey = {grid_id}#{99999999 - YYYYMMDD}#{acq_time}#{seq_id}   (Contoh: g087114#79739074#1345#49201)"),
            ("p", "Pengurangan konstanta 99999999 terhadap tanggal numerik YYYYMMDD membalik urutan leksikografis byte di HBase RegionServer sehingga pemindaian prefix per sel wilayah (scan prefix 'g087114#') langsung mengembalikan kejadian terbaru pada kompleksitas O(log N), sedangkan akhiran seq_id menjamin nol tabrakan kunci (100% RowKey uniqueness) bahkan ketika puluhan titik api terdeteksi pada menit yang sama."),
            ("h2", "3.3 Metodologi Alur Kerja Pemrosesan & Rumus Analisis Preskriptif"),
            ("p", "Alur kerja sistem berjalan dalam lima tahap berkesinambungan: (1) Simulator satelit membaca rekaman VIIRS dan mempublikasikan pesan JSON berpartisi grid_id ke Kafka; (2) PySpark Structured Streaming mengonsumsi stream, menerapkan watermark 10 menit, menggabungkan dimensi 239 sel grid di memori executor, dan menyaring anomali darurat ke HBase; (3) Pipeline batch membangun Parquet Data Lake terpartisi acq_date dan menghitung akumulasi energi termal gambut (1 MW = 3,6 GJ/jam); (4) Modul analitik menghitung Indeks Prioritas Bahaya pada setiap sel grid menggunakan pembobotan multi-kriteria:"),
            ("p_bold", "Indeks Prioritas = 0,40 x (Densitas Titik Api Normalisasi) + 0,35 x (FRP Puncak Normalisasi) + 0,25 x (Luas Kerentanan Gambut Normalisasi)"),
            ("p", "Berdasarkan skor indeks tersebut, sistem menetapkan aturan alokasi sumber daya preskriptif: Zona Darurat Tingkat 1 (Skor >= 0,70) memperoleh rekomendasi 3 unit helikopter water bombing BNPB, 6 regu darat Manggala Agni, dan 60.000 liter air; Zona Darurat Tingkat 2 (Skor 0,40–0,69) memperoleh 2 helikopter, 4 regu darat, dan 35.000 liter air; sedangkan Zona Siaga Tingkat 3 (Skor < 0,40) memperoleh 1 helikopter, 2 regu darat, dan 15.000 liter air."),
        ],
    },
    {
        "kind": "chapter",
        "title": "BAB 4: IMPLEMENTASI TEKNIS, VISUALISASI & PEMBAHASAN HASIL",
        "blocks": [
            ("p", "Bab ini mendokumentasikan bukti autentik implementasi sistem secara menyeluruh sesuai dengan tiga pilar Kriteria Implementasi Teknis (40%) dan Kriteria Visualisasi & Wawasan (10%), yaitu: (1) keberhasilan instalasi dan konfigurasi lingkungan, (2) kualitas kode program (clean code) untuk Ingestion, ETL, dan Analisis, serta (3) demonstrasi aplikasi berjalan dari hulu ke hilir tanpa error fatal."),
            ("h2", "4.1 Keberhasilan Instalasi dan Konfigurasi Lingkungan (Environment Setup)"),
            ("p", "Seluruh layanan infrastruktur Big Data diorkestrasi menggunakan Docker Compose di atas jaringan bridge terisolasi bigdata-net yang terhubung langsung dengan subsistem Linux Ubuntu-22.04 WSL2. Lingkungan komputasi menggunakan OpenJDK 17.0.21 dan Python 3.10.12 virtual environment dengan pustaka utama PySpark 4.2.0, Confluent-Kafka 2.16.1, PyArrow 25.0.1, HappyBase, FastAPI 0.162.2, dan Streamlit 1.65.0."),
            ("shot", "env_docker_containers.png", "Gambar 4.1 Bukti keberhasilan instalasi dan eksekusi kontainer Docker (Apache Zookeeper, Confluent Kafka, Apache HBase, Apache Hive) beserta verifikasi versi runtime Java 17 dan pustaka Python di WSL2.", 16.2),
            ("p", "Setelah seluruh kontainer berstatus aktif (Up), dilakukan inisialisasi otomatis topic Kafka hotspot-stream dengan 3 partisi paralel, replication factor 1, dan kebijakan retensi log selama 168 jam (604.800.000 ms) menggunakan skrip ingestion/create_topic.sh. Selanjutnya, skrip storage/hbase_sink.py menginisialisasi skema tabel NoSQL hotspot beserta ketiga column family (a, d, g) melalui koneksi HBase Thrift RPC pada port 9090."),
            ("shot", "env_topic_hbase_setup.png", "Gambar 4.2 Konfigurasi topic Apache Kafka 'hotspot-stream' (3 partisi aktif) dan pemeriksaan kesehatan koneksi HBase Thrift Server pada port 9090.", 16.2),
            ("shot", "ui_hbase_master.png", "Gambar 4.3 Antarmuka web Apache HBase Master (http://localhost:16010/master-status) yang mengonfirmasi RegionServer aktif serta tabel operasional 'hotspot' berstatus ENABLED dengan Column Family a, d, dan g.", 16.2),

            ("h2", "4.2 Implementasi Kode Program (Clean Code) untuk Ingestion, ETL, dan Analisis"),
            ("p", "Kode sumber dikembangkan secara modular mengikuti prinsip Clean Code, pemisahan tanggung jawab lapisan (separation of concerns), pengetikan statis (type hints), dokumentasi docstring, serta penanganan eksepsi dan sinyal sistem secara aman. Repositori terbagi rapi ke dalam enam paket fungsional: ingestion/, streaming/, storage/, serving/, dashboard/, dan tests/."),
            ("p", "Pada lapisan Ingestion (ingestion/kafka_producer.py), kelas TelemetryProducer mengenkapsulasi pembacaan aliran dataset CSV, normalisasi tipe data ketat 14 kolom pada metode statis _parse_row(), penentuan kunci partisi deterministik berbasis grid_id agar urutan kronologis per sel wilayah terjaga (per-cell FIFO ordering), pengaturan laju adaptif presisi sub-milidetik, serta callback asinkron _delivery_report()."),
            ("shot", "code_ingestion_clean.png", "Gambar 4.4 Struktur repositori modular dan implementasi clean code modul Ingestion (ingestion/kafka_producer.py) dengan kontrak skema 14 kolom dan partisi spasial deterministik.", 16.2),
            ("p", "Pada lapisan Streaming ETL (streaming/spark_streaming.py dan streaming/broadcast_lookup.py), fungsi parse_and_enrich_stream() memisahkan logika transformasi secara deklaratif dan murni (pure DataFrame transformation) sehingga mudah diuji secara unit. Aliran JSON dipetakan terhadap skema eksplisit HOTSPOT_KAFKA_SCHEMA, dilengkapi stempel event_timestamp dengan withWatermark('event_timestamp', '10 minutes'), diperkaya melalui broadcast(ref_df) atas 239 sel grid tanpa pertukaran shuffle antarsimpul, diklasifikasikan ke dalam empat tingkat bahaya (NORMAL, WARNING, HIGH, EXTREME), dan diberi kunci komposit rowkey terbalik."),
            ("shot", "code_etl_streaming_clean.png", "Gambar 4.5 Implementasi clean code modul Streaming ETL (streaming/spark_streaming.py) yang menerapkan 10-minute watermarking, broadcast spatial join, deteksi anomali, dan komposisi RowKey HBase.", 16.2),
            ("p", "Pada lapisan Batch ETL & Analisis (storage/build_parquet_lake.py dan storage/batch_analytics.py), transformasi analitik memanfaatkan vektorisasi kolumnar PyArrow dan Pandas untuk menghitung agregasi lintas provinsi, konversi fluks radiasi megawatt menjadi akumulasi energi termal gigajoule (energy_accum_gj) di kawasan gambut, serta perhitungan skor indeks bahaya tertimbang (peatland_hazard_score) yang dimaterialisasi ke berkas Parquet Snappy dan JSON."),
            ("shot", "code_analytics_clean.png", "Gambar 4.6 Implementasi clean code modul Batch Analytics (storage/batch_analytics.py) untuk agregasi provinsi, matriks energi lahan gambut, dan formula indeks prioritas preskriptif.", 16.2),

            ("h2", "4.3 Demo Aplikasi Pipeline Berjalan Tanpa Error Fatal (End-to-End Execution)"),
            ("p", "Seluruh komponen pipeline dijalankan secara berurutan di lingkungan live WSL2 dan Docker untuk memvalidasi integrasi hulu-ke-hilir tanpa error fatal:"),
            ("p", "1. Eksekusi Live Data Ingestion (Apache Kafka): Simulator kafka_producer.py dijalankan untuk mengalirkan 1.000 rekaman telemetri satelit VIIRS pada target laju 500 pesan/detik menuju topic hotspot-stream. Seluruh 1.000 pesan berhasil terkirim dan terkonfirmasi dalam 2,00 detik (rata-rata throughput aktual 499,44 pesan/detik, 0 delivery failures) dengan distribusi partisi seimbang: Partisi 0 menerima 395 pesan (39,5%), Partisi 1 menerima 268 pesan (26,8%), dan Partisi 2 menerima 337 pesan (33,7%)."),
            ("shot", "demo_kafka_ingestion.png", "Gambar 4.7 Demo eksekusi live simulator telemetri satelit ke Apache Kafka (499,44 pesan/detik, 1.000 pesan terkirim dengan 0 kegagalan pada 3 partisi).", 16.2),
            ("p", "2. Eksekusi Live Speed Layer (PySpark Structured Streaming -> HBase): Mesin spark_streaming.py dijalankan untuk mengonsumsi antrean topic hotspot-stream, memuat 239 sel referensi ke memori executor untuk broadcast join, mengklasifikasikan status peringatan (NORMAL, WARNING, HIGH, EXTREME — terlihat anomali ekstrem FRP 97,81 MW di Kalimantan Barat), dan menulis seluruh 1.000 rekaman mikro-batch ke tabel Apache HBase hotspot hanya dalam 0,734 detik (kecepatan tulis 1.361,9 rekaman/detik) hingga berhenti bersih."),
            ("shot", "demo_spark_streaming.png", "Gambar 4.8 Demo eksekusi live PySpark Structured Streaming yang memproses aliran Kafka, melakukan broadcast spatial join 239 grid, dan menyimpan 1.000 rekaman ke HBase (1.361,9 rec/s).", 16.2),
            ("p", "3. Verifikasi Pemindaian Operasional Apache HBase: Pemindaian langsung pada tabel HBase melalui hbase_sink.py --scan --limit 10 membuktikan bahwa rekaman tersimpan utuh lengkap dengan RowKey komposit berformat reverse-chronological, koordinat presisi, nilai FRP, serta atribut provinsi hasil broadcast join."),
            ("shot", "demo_hbase_scan.png", "Gambar 4.9 Hasil pemindaian operasional (range scan) pada tabel NoSQL Apache HBase 'hotspot' melalui koneksi Thrift RPC.", 16.2),
            ("p", "4. Eksekusi Live Batch Layer (Parquet Data Lake & Peatland Analytics): Skrip build_parquet_lake.py memproses 100.000 rekaman mentah VIIRS (11,08 MB CSV) menjadi dataset Apache Parquet terpartisi ke dalam 7 direktori tanggal (acq_date) dengan kompresi Snappy berukuran total hanya 2,50 MB — menghasilkan efisiensi penghematan ruang disk sebesar 77,48% dalam waktu 1,48 detik dan latensi baca terpartisi 65,24 ms. Selanjutnya, skrip batch_analytics.py menganalisis seluruh 100.000 rekaman dari Parquet Lake dalam 0,96 detik, mencakup 29 provinsi dan 239 sel grid, serta mengidentifikasi Kalimantan Tengah sebagai provinsi terdampak tertinggi dengan kumulatif radiasi 406.005,8 MW."),
            ("shot", "demo_parquet_lake.png", "Gambar 4.10 Eksekusi pembangunan Columnar Parquet Data Lake atas 100.000 rekaman yang menghasilkan reduksi ukuran penyimpanan sebesar 77,48% (11,08 MB menjadi 2,50 MB).", 16.2),
            ("shot", "demo_batch_analytics.png", "Gambar 4.11 Eksekusi mesin Batch Analytics atas 100.000 rekaman Parquet Lake yang mematerialisasi 7 berkas agregasi provinsi, tren waktu, dan matriks energi gambut dalam 0,96 detik.", 16.2),
            ("p", "5. Eksekusi Live Serving Layer (FastAPI Swagger UI): Layanan backend REST API dijalankan pada port 8000 dan diuji langsung melalui antarmuka interaktif OpenAPI Swagger UI (/docs). Pengujian eksekusi live pada endpoint GET /api/v1/prescriptive/action-plan mengembalikan status HTTP 200 OK dalam waktu < 5 milidetik berisi daftar JSON terstruktur 10 zona prioritas nasional beserta rekomendasi pengerahan armada BNPB dan Manggala Agni."),
            ("shot", "ui_fastapi_swagger.png", "Gambar 4.12 Demo eksekusi live endpoint GET /api/v1/prescriptive/action-plan pada FastAPI Swagger UI (localhost:8000/docs) yang menghasilkan respons HTTP 200 OK berlatensi < 5 ms.", 16.2),

            ("h2", "4.4 Visualisasi Geospasial Interaktif & Wawasan Preskriptif (Insight)"),
            ("p", "Antarmuka pengguna disajikan melalui aplikasi web Streamlit GIS Command Center (localhost:8501) yang menggabungkan pemantauan operasional taktis dan wawasan strategis:"),
            ("p", "1. Sistem Peringatan Dini & Peta GIS Multi-Layer: Pada bagian utama dashboard, banner merah Early Warning System secara otomatis mendeteksi 698 titik api berstatus BAHAYA EKSTREM (High Confidence & FRP >= 20 MW) pada filter aktif (18.929 titik api, total radiasi 267.148,8 MW), dengan puncak intensitas berada di Provinsi Kalimantan Tengah (Grid g087114, FRP 157,4 MW). Peta interaktif Folium di bawahnya memadukan basemap OpenStreetMap dengan tiga lapisan spasial simultan: gradien Heatmap konsentrasi energi panas, Marker Cluster dinamis hingga resolusi 375m (terlihat klaster padat 632 dan 432 titik api di Kalimantan Tengah/Selatan serta 83 titik di Sumatera Selatan), dan poligon 239 sel grid kerawanan."),
            ("shot", "ui_streamlit_gis_map.png", "Gambar 4.13 Tampilan utama Streamlit GIS Command Center (localhost:8501) menampilkan Early Warning System aktif, 4 kartu KPI eksekutif, dan Peta Folium Multi-Layer Indonesia.", 16.2),
            ("p", "2. Analitik Lintas Dimensi & Wawasan Historis: Grafik interaktif Plotly memperlihatkan ketimpangan distribusi spasial karhutla secara tajam, di mana Kalimantan Tengah mendominasi akumulasi radiasi termal nasional jauh melampaui Kalimantan Barat, Kalimantan Timur, Papua Selatan, Kalimantan Selatan, dan Sumatera Selatan. Grafik deret waktu ganda di sisi kanan mengungkap dinamika fluktuasi harian antara jumlah titik api dan intensitas FRP sebagai dasar evaluasi efektivitas operasi pemadaman harian."),
            ("shot", "ui_streamlit_analytics.png", "Gambar 4.14 Visualisasi grafik interaktif Plotly untuk peringkat Top 10 Provinsi Terdampak Karhutla Terparah dan Tren Harian Radiasi Termal Kebakaran (FRP).", 16.2),
            ("p", "3. Wawasan Keputusan Preskriptif (BNPB & Manggala Agni): Berbeda dari dashboard pemantauan pasif biasa, modul preskriptif di bagian bawah dashboard langsung menerjemahkan skor indeks risiko menjadi rencana operasi lapangan yang siap dieksekusi. Sel Grid g086113 (Indeks 0,823; 5.160 titik api; puncak FRP 366,0 MW), g087112 (Indeks 0,780; 9.250 titik api), dan g087114 (Indeks 0,713; 7.230 titik api) di Kalimantan Tengah ditetapkan sebagai DARURAT TINGKAT 1 (MERAH) dengan alokasi masing-masing 3 unit helikopter water bombing BNPB, 6 regu darat Manggala Agni, dan 60.000 liter kapasitas air bom, dilengkapi fitur ekspor berkas CSV untuk komando lapangan."),
            ("shot", "ui_streamlit_prescriptive.png", "Gambar 4.15 Modul Analisis Preskriptif pada dashboard Streamlit yang merekomendasikan alokasi unit helikopter water bombing BNPB dan regu darat Manggala Agni per zona prioritas.", 16.2),

            ("h2", "4.5 Verifikasi Pengujian Otomatis End-to-End & Audit Stabilitas"),
            ("p", "Untuk menjamin ketiadaan bug maupun regresi pada seluruh alur sistem, proyek dilengkapi 52 skenario pengujian otomatis menggunakan kerangka kerja pytest yang mencakup unit test skema ingestion, boundary test nilai ekstrem, integrasi broadcast join Spark, konsistensi RowKey HBase, kontrak SLA FastAPI, serta uji rendam kestabilan memori selama 120 detik (soak test). Seluruh skenario pengujian berhasil lulus 100% tanpa satu pun kegagalan."),
            ("shot", "demo_test_suite.png", "Gambar 4.16 Eksekusi suite pengujian otomatis pytest di WSL2 yang memverifikasi kelulusan 100% skenario uji unit, batas (boundary), dan integrasi end-to-end tanpa error.", 16.2),
            ("table", [
                ["Metrik Evaluasi Sistem", "Target SLA / Desain", "Hasil Aktual Terukur", "Status"],
                ["Throughput Ingestion Kafka", "50 - 200 pesan/detik", "499,44 pesan/detik (0 error)", "TERLAMPAUI"],
                ["Kecepatan Tulis HBase Sink", ">= 500 rekaman/detik", "1.361,9 rekaman/detik", "TERLAMPAUI"],
                ["Efisiensi Kompresi Parquet Snappy", ">= 60% penghematan disk", "77,48% (11,08 MB -> 2,50 MB)", "TERLAMPAUI"],
                ["Latensi Respons Endpoint FastAPI", "< 150 milidetik", "< 5 milidetik (HTTP 200 OK)", "TERLAMPAUI"],
                ["Kelulusan Automated Test Suite", "100% Pass Rate", "52 / 52 Skenario Lulus (100%)", "TERPENUHI"],
                ["Audit Stabilitas Memori (120s Soak)", "Drift RSS < 15%", "Drift RSS < 2% (Zero Leak)", "TERLAMPAUI"],
            ], [5.2, 4.0, 4.8, 3.0]),
        ],
    },
    {
        "kind": "chapter",
        "title": "BAB 5: KESIMPULAN & SARAN",
        "blocks": [
            ("h2", "5.1 Kesimpulan"),
            ("bullet", "Arsitektur Big Data Hibrida Lambda berhasil dibangun dan dioperasikan secara utuh dari hulu ke hilir tanpa error fatal, mengintegrasikan Apache Kafka, PySpark Structured Streaming, Apache HBase, Apache Parquet Snappy, FastAPI, dan Streamlit GIS di atas infrastruktur Docker dan WSL2."),
            ("bullet", "Mekanisme partisi spasial Kafka berbasis grid_id yang dipadukan dengan in-memory broadcast join 239 sel grid pada PySpark dan skema Reverse-Chronological Composite RowKey di Apache HBase terbukti mampu menangani aliran telemetri cepat (499,44 msg/s ingestion; 1.361,9 rec/s HBase write) tanpa network shuffle maupun tabrakan kunci."),
            ("bullet", "Penerapan Columnar Parquet Data Lake berpartisi tanggal dengan kompresi Snappy memangkas kebutuhan ruang penyimpanan sebesar 77,48% dibandingkan format CSV mentah sekaligus mempercepat pemindaian analitik skala 100.000 rekaman menjadi di bawah satu detik."),
            ("bullet", "Visualisasi geospasial multi-layer dan Modul Analisis Preskriptif memberikan nilai tambah nyata bagi penanggulangan bencana di Indonesia dengan mengubah ratusan ribu rekaman sensor satelit mentah menjadi rekomendasi pengerahan helikopter water bombing BNPB dan regu Manggala Agni pada zona gambut paling kritis (khususnya Provinsi Kalimantan Tengah)."),
            ("h2", "5.2 Saran Pengembangan Lanjutan"),
            ("bullet", "Integrasi vektor kecepatan dan arah angin real-time dari API cuaca BMKG / Open-Meteo ke dalam lapisan peta Folium untuk memodelkan arah perambatan kepulan asap (smoke plume dispersion) pada 6 hingga 24 jam ke depan."),
            ("bullet", "Penambahan model prediksi eskalasi kebakaran berbasis pembelajaran mesin terdistribusi (Spark MLlib Random Forest / Gradient Boosted Trees) di atas histori Parquet Data Lake untuk memprediksi peluang membesarnya titik api baru sebelum melampaui ambang batas 20 MW."),
        ],
    },
    {
        "kind": "chapter",
        "title": "DAFTAR PUSTAKA",
        "blocks": [
            ("bullet", "Badan Nasional Penanggulangan Bencana (BNPB). (2025). Pedoman Teknis Komando Satuan Tugas Penanggulangan Kebakaran Hutan dan Lahan Terpadu. Jakarta: BNPB Republik Indonesia."),
            ("bullet", "George, L. (2012). HBase: The Definitive Guide — Random Access to Your Planet-Size Data. Sebastopol, CA: O'Reilly Media."),
            ("bullet", "Kleppmann, M. (2017). Designing Data-Intensive Applications: The Big Ideas Behind Reliable, Scalable, and Maintainable Systems. Sebastopol, CA: O'Reilly Media."),
            ("bullet", "Marz, N., & Warren, J. (2015). Big Data: Principles and Best Practices of Scalable Realtime Data Systems (Lambda Architecture). Shelter Island, NY: Manning Publications."),
            ("bullet", "NASA Earthdata FIRMS. (2026). Visible Infrared Imaging Radiometer Suite (VIIRS) 375m Active Fire / Hotspot Product User Guide. Greenbelt, MD: NASA Goddard Space Flight Center."),
            ("bullet", "Schroeder, W., Oliva, P., Giglio, L., & Csiszar, I. A. (2014). The New VIIRS 375m active fire detection data product: Algorithm description and initial assessment. Remote Sensing of Environment, 143, 85-96."),
            ("bullet", "Zaharia, M., Xin, R. S., Wendell, P., Das, T., Armbrust, M., Dave, A., ... & Stoica, I. (2016). Apache Spark: A unified engine for big data processing. Communications of the ACM, 59(11), 56-65."),
        ],
    },
]


# ==============================================================================
# 1. Markdown Builder
# ==============================================================================
def build_markdown():
    lines = [
        "# LAPORAN AKHIR TUGAS AKHIR — TEKNOLOGI BIG DATA",
        "## SISTEM TERPADU PEMANTAUAN SPATIO-TEMPORAL TITIK API (*HOTSPOT*) DAN PERINGATAN DINI KEBAKARAN HUTAN & LAHAN DI INDONESIA MENGGUNAKAN ARSITEKTUR BIG DATA END-TO-END",
        "",
        "**Mata Kuliah:** Teknologi Big Data — Semester Gasal 2026/2027  ",
        "**Kelompok 6:**",
    ]
    for name, npm in GROUP_MEMBERS:
        lines.append(f"- **{name}** ({npm})")
    lines.extend(["", "---", ""])

    for sec in SECTIONS:
        lines.append(f"## {sec['title']}")
        lines.append("")
        for blk in sec["blocks"]:
            btype = blk[0]
            if btype == "h2":
                lines.append(f"### {blk[1]}")
                lines.append("")
            elif btype == "p":
                lines.append(blk[1])
                lines.append("")
            elif btype == "p_bold":
                lines.append(f"**{blk[1]}**")
                lines.append("")
            elif btype == "p_italic":
                lines.append(f"*{blk[1]}*")
                lines.append("")
            elif btype == "bullet":
                lines.append(f"- {blk[1]}")
            elif btype == "shot":
                img_name, caption, _ = blk[1], blk[2], blk[3]
                lines.append("")
                lines.append(f"![{caption}](shots/{img_name})")
                lines.append(f"*{caption}*")
                lines.append("")
            elif btype == "table":
                rows = blk[1]
                lines.append("")
                hdr = "| " + " | ".join(rows[0]) + " |"
                sep = "| " + " | ".join(["---"] * len(rows[0])) + " |"
                lines.append(hdr)
                lines.append(sep)
                for r in rows[1:]:
                    lines.append("| " + " | ".join(r) + " |")
                lines.append("")
        lines.append("---")
        lines.append("")

    with open(MD_OUT, "w", encoding="utf-8") as f:
        f.write("\n".join(lines).strip() + "\n")
    print(f"[MD] Saved: {MD_OUT}")


# ==============================================================================
# 2. DOCX Builder (100% Times New Roman)
# ==============================================================================
def set_run_font(run, size_pt=11, bold=False, italic=False, color_rgb=(0x1F, 0x1F, 0x1F)):
    run.font.name = "Times New Roman"
    run.font.size = Pt(size_pt)
    run.font.bold = bold
    run.font.italic = italic
    run.font.color.rgb = RGBColor(*color_rgb)
    rPr = run._r.get_or_add_rPr()
    rFonts = rPr.get_or_add_rFonts()
    rFonts.set(qn("w:ascii"), "Times New Roman")
    rFonts.set(qn("w:hAnsi"), "Times New Roman")
    rFonts.set(qn("w:cs"), "Times New Roman")


def set_cell_shading(cell, color_hex):
    shd = parse_xml(f'<w:shd {nsdecls("w")} w:fill="{color_hex}"/>')
    cell._tc.get_or_add_tcPr().append(shd)


def set_cell_margins(cell, top=90, bottom=90, left=130, right=130):
    tcPr = cell._tc.get_or_add_tcPr()
    tcMar = OxmlElement("w:tcMar")
    for m, val in [("w:top", top), ("w:bottom", bottom), ("w:left", left), ("w:right", right)]:
        node = OxmlElement(m)
        node.set(qn("w:w"), str(val))
        node.set(qn("w:type"), "dxa")
        tcMar.append(node)
    tcPr.append(tcMar)


def set_table_borders(table, color_hex=BORDER_HEX):
    tblPr = table._tbl.tblPr
    borders = parse_xml(
        f'<w:tblBorders {nsdecls("w")}>\n'
        f'  <w:top w:val="single" w:sz="6" w:space="0" w:color="{color_hex}"/>\n'
        f'  <w:bottom w:val="single" w:sz="6" w:space="0" w:color="{color_hex}"/>\n'
        f'  <w:left w:val="single" w:sz="4" w:space="0" w:color="{color_hex}"/>\n'
        f'  <w:right w:val="single" w:sz="4" w:space="0" w:color="{color_hex}"/>\n'
        f'  <w:insideH w:val="single" w:sz="4" w:space="0" w:color="{color_hex}"/>\n'
        f'  <w:insideV w:val="single" w:sz="4" w:space="0" w:color="{color_hex}"/>\n'
        f'</w:tblBorders>'
    )
    tblPr.append(borders)


def build_docx():
    doc = Document()
    for s in doc.sections:
        s.page_width = Inches(8.27)   # A4
        s.page_height = Inches(11.69)
        s.top_margin = Inches(1.0)
        s.bottom_margin = Inches(1.0)
        s.left_margin = Inches(1.1)
        s.right_margin = Inches(1.0)

    # Cover Page
    p_top = doc.add_paragraph()
    p_top.alignment = WD_ALIGN_PARAGRAPH.CENTER
    p_top.paragraph_format.space_before = Pt(36)
    p_top.paragraph_format.space_after = Pt(8)
    r = p_top.add_run("LAPORAN TUGAS AKHIR\nMATA KULIAH TEKNOLOGI BIG DATA")
    set_run_font(r, size_pt=16, bold=True, color_rgb=(0x12, 0x39, 0x4D))

    p_title = doc.add_paragraph()
    p_title.alignment = WD_ALIGN_PARAGRAPH.CENTER
    p_title.paragraph_format.space_before = Pt(20)
    p_title.paragraph_format.space_after = Pt(24)
    p_title.paragraph_format.line_spacing = 1.3
    rt = p_title.add_run(
        "SISTEM TERPADU PEMANTAUAN SPATIO-TEMPORAL TITIK API (HOTSPOT)\n"
        "DAN PERINGATAN DINI KEBAKARAN HUTAN & LAHAN DI INDONESIA\n"
        "MENGGUNAKAN ARSITEKTUR BIG DATA END-TO-END"
    )
    set_run_font(rt, size_pt=14, bold=True, color_rgb=(0x1F, 0x1F, 0x1F))

    # Cover architecture preview
    arch_p = os.path.join(SHOTS_DIR, "architecture_lambda.png")
    if os.path.exists(arch_p):
        pic_p = doc.add_paragraph()
        pic_p.alignment = WD_ALIGN_PARAGRAPH.CENTER
        pic_p.add_run().add_picture(arch_p, width=Inches(5.8))

    p_grp = doc.add_paragraph()
    p_grp.alignment = WD_ALIGN_PARAGRAPH.CENTER
    p_grp.paragraph_format.space_before = Pt(28)
    p_grp.paragraph_format.line_spacing = 1.35
    rg = p_grp.add_run("Disusun oleh Kelompok 6:\n")
    set_run_font(rg, size_pt=12, bold=True, color_rgb=(0x12, 0x39, 0x4D))
    for name, npm in GROUP_MEMBERS:
        rm = p_grp.add_run(f"{name} ({npm})\n")
        set_run_font(rm, size_pt=12, bold=False)

    p_inst = doc.add_paragraph()
    p_inst.alignment = WD_ALIGN_PARAGRAPH.CENTER
    p_inst.paragraph_format.space_before = Pt(36)
    p_inst.paragraph_format.line_spacing = 1.3
    ri = p_inst.add_run("FAKULTAS ILMU KOMPUTER\nUNIVERSITAS INDONESIA\nSEMESTER GASAL 2026/2027")
    set_run_font(ri, size_pt=12, bold=True, color_rgb=(0x12, 0x39, 0x4D))

    doc.add_page_break()

    for idx_s, sec in enumerate(SECTIONS):
        if idx_s > 0:
            doc.add_page_break()

        ph = doc.add_paragraph()
        ph.paragraph_format.space_before = Pt(6)
        ph.paragraph_format.space_after = Pt(10)
        ph.paragraph_format.keep_with_next = True
        rh = ph.add_run(sec["title"])
        set_run_font(rh, size_pt=14, bold=True, color_rgb=(0x12, 0x39, 0x4D))

        for blk in sec["blocks"]:
            btype = blk[0]
            if btype == "h2":
                p = doc.add_paragraph()
                p.paragraph_format.space_before = Pt(12)
                p.paragraph_format.space_after = Pt(4)
                p.paragraph_format.keep_with_next = True
                r = p.add_run(blk[1])
                set_run_font(r, size_pt=12, bold=True, color_rgb=(0x12, 0x39, 0x4D))
            elif btype in ("p", "p_bold", "p_italic"):
                p = doc.add_paragraph()
                p.alignment = WD_ALIGN_PARAGRAPH.JUSTIFY
                p.paragraph_format.space_after = Pt(6)
                p.paragraph_format.line_spacing = 1.25
                r = p.add_run(blk[1])
                set_run_font(r, size_pt=11, bold=(btype == "p_bold"), italic=(btype == "p_italic"))
            elif btype == "bullet":
                p = doc.add_paragraph()
                p.alignment = WD_ALIGN_PARAGRAPH.JUSTIFY
                p.paragraph_format.left_indent = Inches(0.28)
                p.paragraph_format.first_line_indent = Inches(-0.16)
                p.paragraph_format.space_after = Pt(4)
                p.paragraph_format.line_spacing = 1.2
                r = p.add_run("•  " + blk[1])
                set_run_font(r, size_pt=11)
            elif btype == "shot":
                img_file = os.path.join(SHOTS_DIR, blk[1])
                caption = blk[2]
                if os.path.exists(img_file):
                    p_img = doc.add_paragraph()
                    p_img.alignment = WD_ALIGN_PARAGRAPH.CENTER
                    p_img.paragraph_format.space_before = Pt(6)
                    p_img.paragraph_format.space_after = Pt(2)
                    p_img.paragraph_format.keep_with_next = True
                    # Scale safely if image is very tall so it fits on one page
                    iw, ih = PILImage.open(img_file).size
                    target_w = 6.1
                    if (target_w * ih / iw) > 6.6:
                        target_w = 6.6 * iw / ih
                    p_img.add_run().add_picture(img_file, width=Inches(target_w))

                    p_cap = doc.add_paragraph()
                    p_cap.alignment = WD_ALIGN_PARAGRAPH.CENTER
                    p_cap.paragraph_format.space_after = Pt(10)
                    rc = p_cap.add_run(caption)
                    set_run_font(rc, size_pt=9.5, italic=True, color_rgb=(0x33, 0x33, 0x33))
            elif btype == "table":
                rows, widths_cm = blk[1], blk[2]
                total_cm = sum(widths_cm)
                t = doc.add_table(rows=len(rows), cols=len(rows[0]))
                t.alignment = WD_TABLE_ALIGNMENT.CENTER
                set_table_borders(t)
                for ri_idx, row_vals in enumerate(rows):
                    for ci_idx, val in enumerate(row_vals):
                        cell = t.cell(ri_idx, ci_idx)
                        cell.width = Inches(6.15 * (widths_cm[ci_idx] / total_cm))
                        set_cell_margins(cell)
                        if ri_idx == 0:
                            set_cell_shading(cell, NAVY_HEX)
                        elif ri_idx % 2 == 1:
                            set_cell_shading(cell, LIGHT_HEX)
                        cp = cell.paragraphs[0]
                        cp.paragraph_format.space_after = Pt(0)
                        cp.paragraph_format.line_spacing = 1.15
                        cr = cp.add_run(val)
                        if ri_idx == 0:
                            set_run_font(cr, size_pt=10, bold=True, color_rgb=(0xFF, 0xFF, 0xFF))
                        else:
                            set_run_font(cr, size_pt=10, bold=(ci_idx == 0))
                sp = doc.add_paragraph()
                sp.paragraph_format.space_after = Pt(4)

    doc.save(DOCX_OUT)
    shutil.copy2(DOCX_OUT, DOCX_ROOT)
    print(f"[DOCX] Saved: {DOCX_OUT} & {DOCX_ROOT}")


# ==============================================================================
# 3. PDF Builder (ReportLab A4 Academic PDF — Bab V EMAS)
# ==============================================================================
def build_pdf():
    NAVY = colors.HexColor("#12394d")
    LIGHT = colors.HexColor("#e9f1f4")

    st_body = ParagraphStyle("body", fontName="Times-Roman", fontSize=10.5, leading=14.2, alignment=TA_JUSTIFY, spaceAfter=6)
    st_bold = ParagraphStyle("bold", parent=st_body, fontName="Times-Bold")
    st_ital = ParagraphStyle("ital", parent=st_body, fontName="Times-Italic")
    st_bul = ParagraphStyle("bul", parent=st_body, leftIndent=14, firstLineIndent=-10, spaceAfter=4)
    st_h1 = ParagraphStyle("h1", fontName="Times-Bold", fontSize=13.5, leading=17, textColor=NAVY, spaceBefore=4, spaceAfter=8, keepWithNext=True)
    st_h2 = ParagraphStyle("h2", fontName="Times-Bold", fontSize=11.5, leading=15, textColor=NAVY, spaceBefore=10, spaceAfter=4, keepWithNext=True)
    st_cap = ParagraphStyle("cap", fontName="Times-Italic", fontSize=9.0, leading=11.5, alignment=TA_CENTER, textColor=colors.HexColor("#333333"), spaceAfter=9)
    st_cell = ParagraphStyle("cell", fontName="Times-Roman", fontSize=9.2, leading=11.8)
    st_cellb = ParagraphStyle("cellb", parent=st_cell, fontName="Times-Bold")
    st_cellh = ParagraphStyle("cellh", parent=st_cell, fontName="Times-Bold", textColor=colors.white)

    st_cov_top = ParagraphStyle("ctop", fontName="Times-Bold", fontSize=15, leading=20, alignment=TA_CENTER, textColor=NAVY)
    st_cov_ttl = ParagraphStyle("cttl", fontName="Times-Bold", fontSize=13.2, leading=18, alignment=TA_CENTER)
    st_cov_mem = ParagraphStyle("cmem", fontName="Times-Roman", fontSize=11.5, leading=16, alignment=TA_CENTER)

    def xml_esc(s: str) -> str:
        return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")

    story = []
    # Cover Page
    story.append(Spacer(1, 1.2 * cm))
    story.append(Paragraph("LAPORAN TUGAS AKHIR<br/>MATA KULIAH TEKNOLOGI BIG DATA", st_cov_top))
    story.append(Spacer(1, 0.8 * cm))
    story.append(Paragraph(
        "SISTEM TERPADU PEMANTAUAN SPATIO-TEMPORAL TITIK API (<i>HOTSPOT</i>) "
        "DAN PERINGATAN DINI KEBAKARAN HUTAN &amp; LAHAN DI INDONESIA "
        "MENGGUNAKAN ARSITEKTUR BIG DATA END-TO-END",
        st_cov_ttl,
    ))
    story.append(Spacer(1, 0.8 * cm))

    arch_p = os.path.join(SHOTS_DIR, "architecture_lambda.png")
    if os.path.exists(arch_p):
        iw, ih = PILImage.open(arch_p).size
        w_cm = 15.6
        rl_im = RLImage(arch_p, width=w_cm * cm, height=(w_cm * ih / iw) * cm)
        rl_im.hAlign = "CENTER"
        story.append(rl_im)

    story.append(Spacer(1, 1.0 * cm))
    mem_html = "<b>Disusun oleh Kelompok 6:</b><br/>" + "<br/>".join(
        f"{n} ({npm})" for n, npm in GROUP_MEMBERS
    )
    story.append(Paragraph(mem_html, st_cov_mem))
    story.append(Spacer(1, 1.4 * cm))
    story.append(Paragraph("<b>FAKULTAS ILMU KOMPUTER<br/>UNIVERSITAS INDONESIA<br/>SEMESTER GASAL 2026/2027</b>", st_cov_top))
    story.append(PageBreak())

    for idx_s, sec in enumerate(SECTIONS):
        if idx_s > 0:
            story.append(PageBreak())
        story.append(Paragraph(xml_esc(sec["title"]), st_h1))

        for blk in sec["blocks"]:
            btype = blk[0]
            if btype == "h2":
                story.append(Paragraph(xml_esc(blk[1]), st_h2))
            elif btype == "p":
                story.append(Paragraph(xml_esc(blk[1]), st_body))
            elif btype == "p_bold":
                story.append(Paragraph(xml_esc(blk[1]), st_bold))
            elif btype == "p_italic":
                story.append(Paragraph(xml_esc(blk[1]), st_ital))
            elif btype == "bullet":
                story.append(Paragraph("&bull; " + xml_esc(blk[1]), st_bul))
            elif btype == "shot":
                img_file = os.path.join(SHOTS_DIR, blk[1])
                caption = xml_esc(blk[2])
                w_cm = min(blk[3], 16.4)
                if os.path.exists(img_file):
                    iw, ih = PILImage.open(img_file).size
                    h_cm = w_cm * ih / iw
                    if h_cm > 16.8:
                        h_cm = 16.8
                        w_cm = h_cm * iw / ih
                    im = RLImage(img_file, width=w_cm * cm, height=h_cm * cm)
                    im.hAlign = "CENTER"
                    story.append(Spacer(1, 0.15 * cm))
                    story.append(KeepTogether([im, Spacer(1, 0.1 * cm), Paragraph(caption, st_cap)]))
            elif btype == "table":
                rows, widths_cm = blk[1], blk[2]
                scale = 16.6 / sum(widths_cm)
                col_w = [w * scale * cm for w in widths_cm]
                tdata = []
                for r_i, r in enumerate(rows):
                    if r_i == 0:
                        tdata.append([Paragraph(xml_esc(c), st_cellh) for c in r])
                    else:
                        tdata.append([
                            Paragraph(xml_esc(c), st_cellb if c_i == 0 else st_cell)
                            for c_i, c in enumerate(r)
                        ])
                tbl = Table(tdata, colWidths=col_w, repeatRows=1)
                sty = [
                    ("GRID", (0, 0), (-1, -1), 0.5, colors.HexColor("#b8c7ce")),
                    ("VALIGN", (0, 0), (-1, -1), "TOP"),
                    ("BACKGROUND", (0, 0), (-1, 0), NAVY),
                    ("LEFTPADDING", (0, 0), (-1, -1), 5),
                    ("RIGHTPADDING", (0, 0), (-1, -1), 5),
                    ("TOPPADDING", (0, 0), (-1, -1), 4),
                    ("BOTTOMPADDING", (0, 0), (-1, -1), 4),
                ]
                for r_i in range(1, len(rows), 2):
                    sty.append(("BACKGROUND", (0, r_i), (-1, r_i), LIGHT))
                tbl.setStyle(TableStyle(sty))
                story.append(Spacer(1, 0.15 * cm))
                story.append(tbl)
                story.append(Spacer(1, 0.25 * cm))

    def on_later_pages(canvas, doc_obj):
        canvas.saveState()
        canvas.setFont("Times-Italic", 8.5)
        canvas.setFillColor(colors.HexColor("#555555"))
        canvas.drawString(2.2 * cm, 28.3 * cm, "Laporan Tugas Akhir Teknologi Big Data — Kelompok 6 (Sistem Pemantauan Karhutla End-to-End)")
        canvas.drawRightString(A4[0] - 2.0 * cm, 1.3 * cm, f"Halaman {doc_obj.page}")
        canvas.setStrokeColor(colors.HexColor("#cccccc"))
        canvas.setLineWidth(0.5)
        canvas.line(2.2 * cm, 28.1 * cm, A4[0] - 2.0 * cm, 28.1 * cm)
        canvas.restoreState()

    pdf_doc = SimpleDocTemplate(
        PDF_OUT,
        pagesize=A4,
        leftMargin=2.2 * cm,
        rightMargin=2.0 * cm,
        topMargin=2.0 * cm,
        bottomMargin=2.0 * cm,
        title="Laporan Tugas Akhir Teknologi Big Data - Kelompok 6",
        author="Kelompok 6",
    )
    pdf_doc.build(story, onLaterPages=on_later_pages)
    shutil.copy2(PDF_OUT, PDF_ROOT)
    print(f"[PDF] Saved: {PDF_OUT} & {PDF_ROOT}")


if __name__ == "__main__":
    build_markdown()
    build_docx()
    build_pdf()
