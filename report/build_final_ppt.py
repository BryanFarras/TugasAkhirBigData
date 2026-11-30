#!/usr/bin/env python3
"""
report/build_final_ppt.py
Builds the synchronized Final Project Slide Presentation:
  1. report/SLIDE_PRESENTASI_TUGAS_AKHIR.md (with embedded screenshots)
  2. report/PPT_Tugas_Akhir_Kelompok6.pptx (and root copy) — 16:9 Widescreen PowerPoint
"""

import os
import shutil
from PIL import Image as PILImage

from pptx import Presentation
from pptx.util import Inches, Pt
from pptx.dml.color import RGBColor
from pptx.enum.text import PP_ALIGN, MSO_ANCHOR
from pptx.enum.shapes import MSO_SHAPE

REPORT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(REPORT_DIR)
SHOTS_DIR = os.path.join(REPORT_DIR, "shots")

MD_SLIDES_OUT = os.path.join(REPORT_DIR, "SLIDE_PRESENTASI_TUGAS_AKHIR.md")
PPTX_OUT = os.path.join(REPORT_DIR, "PPT_Tugas_Akhir_Kelompok6.pptx")
PPTX_ROOT = os.path.join(PROJECT_ROOT, "PPT_Tugas_Akhir_Kelompok6.pptx")

C_NAVY = RGBColor(0x12, 0x39, 0x4D)
C_DARK = RGBColor(0x1E, 0x29, 0x3B)
C_RED = RGBColor(0xC0, 0x39, 0x2B)
C_ACCENT = RGBColor(0x02, 0x84, 0xC7)
C_BG = RGBColor(0xF8, 0xFA, 0xFC)
C_CARD = RGBColor(0xFF, 0xFF, 0xFF)
C_BORDER = RGBColor(0xCB, 0xD5, 0xE1)
C_MUTED = RGBColor(0x47, 0x55, 0x69)
C_WHITE = RGBColor(0xFF, 0xFF, 0xFF)

GROUP_MEMBERS = [
    ("Muhammad Bryan Farras", "2306230975"),
    ("Mirza Adi Raffiansyah", "2306210323"),
    ("Calvin Wirathama Katoroy", "2306242395"),
    ("Salim", "2306204604"),
]

SLIDES_SPEC = [
    {
        "num": 2,
        "tag": "KRITERIA 1 • DEFINISI MASALAH & JUSTIFIKASI BIG DATA (15%)",
        "title": "Latar Belakang Krisis Karhutla & Justifikasi Big Data 4V",
        "layout": "two_cards",
        "left_title": "Urgensi Masalah & Kegagalan RDBMS",
        "left_bullets": [
            "Kebakaran lahan gambut Sumatera & Kalimantan melepaskan radiasi panas (FRP) persisten & kabut asap lintas batas.",
            "Sistem RDBMS konvensional mengalami jeda agregasi 4–12 jam serta pasif (tanpa rekomendasi alokasi armada).",
            "Bottleneck RDBMS: Write-lock contention saat ingestion ratusan event/s, degradasi indeks B-Tree pada jutaan baris, dan boros disk 4–5x dibanding kolumnar.",
        ],
        "right_title": "Pemenuhan Karakteristik Big Data 4V",
        "right_bullets": [
            "Volume: 100.000 observasi aktual VIIRS 375m (11,08 MB CSV; 18 atribut) hingga proyeksi 1.000.000 baris.",
            "Velocity: Aliran telemetri kontinu 50–500 pesan/detik (burst >1.000 msg/s), target latensi deteksi < 3 detik.",
            "Variety: Stream JSON 14 kolom + poligon 239 sel grid 1°×1° + 29 provinsi + luas kerentanan gambut (Ha).",
            "Veracity: Watermarking 10 menit, karantina data korup, & filter confidence='high' + FRP >= 20 MW.",
        ],
    },
    {
        "num": 3,
        "tag": "KRITERIA 2 • ARSITEKTUR & METODOLOGI (25%)",
        "title": "Arsitektur Solusi: End-to-End Hybrid Lambda Architecture",
        "layout": "full_image",
        "img": "architecture_lambda.png",
        "caption": "Alur Hulu-ke-Hilir: NASA VIIRS -> Apache Kafka (3 Partisi) -> Speed Layer (PySpark + HBase) & Batch Layer (Parquet Snappy) -> FastAPI (<5ms) -> Streamlit GIS & DSS BNPB.",
    },
    {
        "num": 4,
        "tag": "IMPLEMENTASI TEKNIS 3A • INSTALASI & KONFIGURASI ENVIRONMENT",
        "title": "Orkestrasi Kontainer Docker, WSL2 Runtime & Inisialisasi Skema",
        "layout": "dual_image",
        "img1": "env_docker_containers.png",
        "cap1": "Stack Docker Aktif (Zookeeper, Kafka, HBase, Hive) & Runtime WSL2 (Java 17, PySpark 4.2, FastAPI, Streamlit)",
        "img2": "env_topic_hbase_setup.png",
        "cap2": "Inisialisasi Topic Kafka 'hotspot-stream' (3 Partisi, Retensi 168 Jam) & Koneksi HBase Thrift (:9090)",
    },
    {
        "num": 5,
        "tag": "IMPLEMENTASI TEKNIS 3A • VERIFIKASI STORAGE OPERASIONAL NOSQL",
        "title": "Apache HBase Master Web UI & Inovasi Reverse-Chronological RowKey",
        "layout": "image_right",
        "img": "ui_hbase_master.png",
        "bullets": [
            "HBase Master UI (:16010) mengonfirmasi RegionServer aktif dan tabel operasional 'hotspot' berstatus ENABLED.",
            "Tiga Column Family terpisah sesuai akses: 'd' (telemetri sensor), 'g' (dimensi grid provinsi & gambut), 'a' (alert kritis).",
            "Desain Composite RowKey: grid_id#(99999999-YYYYMMDD)#acq_time#seq_id.",
            "Menjamin data terbaru selalu di urutan pertama secara leksikografis O(log N) dengan 0% collision.",
        ],
    },
    {
        "num": 6,
        "tag": "IMPLEMENTASI TEKNIS 3B • CLEAN CODE INGESTION LAYER",
        "title": "Struktur Repositori Modular & Clean Code Kafka Producer",
        "layout": "image_right",
        "img": "code_ingestion_clean.png",
        "bullets": [
            "Arsitektur kode modular terbagi dalam 6 paket: ingestion/, streaming/, storage/, serving/, dashboard/, tests/.",
            "Kelas TelemetryProducer menerapkan kontrak JSON ketat 14 kolom pada metode statis _parse_row().",
            "Partisi deterministik menggunakan key=grid_id guna menjamin urutan waktu FIFO per sel wilayah 1°×1°.",
            "Dilengkapi adaptive rate limiter sub-milidetik & graceful SIGINT/SIGTERM queue flush.",
        ],
    },
    {
        "num": 7,
        "tag": "IMPLEMENTASI TEKNIS 3B • CLEAN CODE STREAMING ETL",
        "title": "Clean Code PySpark Structured Streaming & Broadcast Spatial Join",
        "layout": "image_right",
        "img": "code_etl_streaming_clean.png",
        "bullets": [
            "Transformasi DataFrame murni pada parse_and_enrich_stream() memudahkan pengujian otomatis.",
            "Menerapkan withWatermark('event_timestamp', '10 minutes') untuk menangani keterlambatan transmisi satelit.",
            "In-Memory Broadcast Join (broadcast(ref_df)) menggabungkan 239 sel grid tanpa network shuffle.",
            "Deteksi anomali otomatis mengklasifikasikan level EXTREME, HIGH (conf='high' & FRP>=20 MW), WARNING, NORMAL.",
        ],
    },
    {
        "num": 8,
        "tag": "IMPLEMENTASI TEKNIS 3B • CLEAN CODE BATCH ETL & ANALISIS",
        "title": "Clean Code Parquet Data Lake & Matriks Energi Lahan Gambut",
        "layout": "image_right",
        "img": "code_analytics_clean.png",
        "bullets": [
            "Pipeline batch memanfaatkan vektorisasi kolumnar PyArrow & kompresi Snappy terpartisi acq_date.",
            "Menghitung agregasi provinsi (hotspot_count, total_frp, avg_frp, max_frp) atas 100.000 rekaman.",
            "Mengalkulasi Peatland Thermal Energy Accumulation Matrix dalam satuan Gigajoule (1 MW = 3,6 GJ/jam).",
            "Menghitung peatland_hazard_score multi-kriteria (40% Densitas + 35% FRP Puncak + 25% Luas Gambut).",
        ],
    },
    {
        "num": 9,
        "tag": "IMPLEMENTASI TEKNIS 3C • DEMO APLIKASI BERJALAN TANPA ERROR",
        "title": "Demo Live Speed Layer: Kafka Ingestion -> PySpark -> HBase Sink",
        "layout": "dual_image",
        "img1": "demo_kafka_ingestion.png",
        "cap1": "Kafka Producer Live: 1.000 event terkirim dalam 2,00s (499,44 msg/s, 0 error) terbagi ke 3 partisi",
        "img2": "demo_spark_streaming.png",
        "cap2": "PySpark Streaming Live: Broadcast join 239 grid & tulis mikro-batch ke HBase (1.361,9 rekaman/detik)",
    },
    {
        "num": 10,
        "tag": "IMPLEMENTASI TEKNIS 3C • DEMO DUAL STORAGE & BATCH ANALYTICS",
        "title": "Demo Live HBase Scan & Efisiensi Parquet Data Lake (Hemat 77,48%)",
        "layout": "dual_image",
        "img1": "demo_hbase_scan.png",
        "cap1": "HBase Thrift Range Scan: Validasi pembacaan cepat Reverse-Chronological RowKey & pengayaan provinsi",
        "img2": "demo_parquet_lake.png",
        "cap2": "Parquet Snappy Build (100k baris): CSV 11,08 MB -> Parquet 2,50 MB (Reduksi 77,48%, proses 1,48 detik)",
    },
    {
        "num": 11,
        "tag": "IMPLEMENTASI TEKNIS 3C • DEMO BATCH ENGINE & SERVING REST API",
        "title": "Demo Live Batch Analytics & FastAPI Swagger UI (SLA < 5 ms)",
        "layout": "dual_image",
        "img1": "demo_batch_analytics.png",
        "cap1": "Batch Analytics (0,96s): 29 Provinsi & 239 Grid dievaluasi; Kalimantan Tengah tertinggi (406.005,8 MW)",
        "img2": "ui_fastapi_swagger.png",
        "cap2": "FastAPI Live (/docs): Eksekusi GET /api/v1/prescriptive/action-plan mengembalikan HTTP 200 JSON (<5 ms)",
    },
    {
        "num": 12,
        "tag": "VISUALISASI & WAWASAN (10%) • PETA SPATIO-TEMPORAL INTERAKTIF",
        "title": "Streamlit GIS Command Center: Early Warning & Peta Multi-Layer",
        "layout": "image_right",
        "img": "ui_streamlit_gis_map.png",
        "bullets": [
            "Early Warning Banner aktif mendeteksi 698 titik api BAHAYA EKSTREM (puncak 157,4 MW di Grid g087114 Kalteng).",
            "4 Kartu KPI Eksekutif merangkum 18.929 titik api aktif dan radiasi kumulatif 267.148,8 MW.",
            "Peta interaktif Folium memadukan OpenStreetMap, Thermal Heatmap, Marker Cluster 375m (klaster 632 & 432 titik di Kalimantan), serta 239 Grid Risiko.",
        ],
    },
    {
        "num": 13,
        "tag": "VISUALISASI & WAWASAN (10%) • ANALITIK HISTORIS LINTAS DIMENSI",
        "title": "Wawasan Spasial-Temporal: Ranking Provinsi & Tren Harian FRP",
        "layout": "image_right",
        "img": "ui_streamlit_analytics.png",
        "bullets": [
            "Visualisasi interaktif Plotly mengungkap konsentrasi ekstrem karhutla pada provinsi berlahan gambut luas.",
            "Kalimantan Tengah mendominasi total FRP nasional, disusul Kalimantan Barat, Kalimantan Timur, Papua Selatan, Kalsel, dan Sumsel.",
            "Grafik sumbu ganda memetakan korelasi fluktuasi jumlah titik api harian terhadap lonjakan energi radiasi MW.",
        ],
    },
    {
        "num": 14,
        "tag": "VISUALISASI & WAWASAN (10%) • KEPUTUSAN PRESKRIPTIF (GRADE A)",
        "title": "Modul Analisis Preskriptif: Alokasi Armada BNPB & Manggala Agni",
        "layout": "image_right",
        "img": "ui_streamlit_prescriptive.png",
        "bullets": [
            "Mentransformasi data telemetri menjadi rekomendasi pengerahan sumber daya taktis berbasis Indeks Prioritas.",
            "Grid g086113 (Skor 0,823), g087112 (0,780), dan g087114 (0,713) di Kalteng berstatus DARURAT TINGKAT 1 (MERAH).",
            "Rekomendasi otomatis per zona merah: 3 Helikopter Water Bombing BNPB, 6 Regu Manggala Agni, & 60.000 L air.",
            "Dilengkapi fitur ekspor Rencana Operasi (.CSV) siap pakai bagi pusat komando lapangan.",
        ],
    },
    {
        "num": 15,
        "tag": "VERIFIKASI MUTU, KESIMPULAN & VIDEO PEMAPARAN",
        "title": "Hasil Uji Otomatis (52/52 Lulus), Kesimpulan & Tautan Video",
        "layout": "image_right",
        "img": "demo_test_suite.png",
        "bullets": [
            "52/52 skenario pytest (Unit, Boundary, E2E Integration, Latency <3s, & 120s Memory Soak Audit) LULUS 100%.",
            "Solusi Lambda Big Data terbukti mengatasi limitasi RDBMS: hemat disk 77,48%, HBase write 1.361,9 rec/s, API <5 ms.",
            "Memberikan dampak nyata peringatan dini & optimasi pengerahan armada karhutla nasional.",
            "Tautan Video Pemaparan YouTube: [Sematkan URL YouTube Kelompok 6 di Sini Sebelum Upload EMAS]",
        ],
    },
]


def add_header_bar(slide, prs, tag_text: str, title_text: str, slide_num: int, total_slides: int = 15):
    # Subtle light background
    bg = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, 0, 0, prs.slide_width, prs.slide_height)
    bg.fill.solid()
    bg.fill.fore_color.rgb = C_BG
    bg.line.fill.background()

    # Top navy accent strip
    top_bar = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, 0, 0, prs.slide_width, Inches(1.05))
    top_bar.fill.solid()
    top_bar.fill.fore_color.rgb = C_NAVY
    top_bar.line.fill.background()

    tb = slide.shapes.add_textbox(Inches(0.5), Inches(0.10), Inches(11.5), Inches(0.90))
    tf = tb.text_frame
    tf.word_wrap = True
    p1 = tf.paragraphs[0]
    r1 = p1.add_run()
    r1.text = tag_text
    r1.font.name = "Calibri"
    r1.font.size = Pt(11)
    r1.font.bold = True
    r1.font.color.rgb = RGBColor(0x7D, 0xD3, 0xFC)

    p2 = tf.add_paragraph()
    r2 = p2.add_run()
    r2.text = title_text
    r2.font.name = "Calibri"
    r2.font.size = Pt(22)
    r2.font.bold = True
    r2.font.color.rgb = C_WHITE

    # Footer bar
    ft = slide.shapes.add_textbox(Inches(0.5), Inches(7.12), Inches(12.33), Inches(0.30))
    ftf = ft.text_frame
    fp = ftf.paragraphs[0]
    fp.alignment = PP_ALIGN.RIGHT
    fr = fp.add_run()
    fr.text = f"Kelompok 6 • Tugas Akhir Teknologi Big Data 2026/2027  |  Slide {slide_num} / {total_slides}"
    fr.font.name = "Calibri"
    fr.font.size = Pt(10)
    fr.font.color.rgb = C_MUTED


def add_fitted_picture(slide, img_path: str, box_x: float, box_y: float, box_w: float, box_h: float):
    if not os.path.exists(img_path):
        return
    iw, ih = PILImage.open(img_path).size
    img_ratio = iw / ih
    box_ratio = box_w / box_h
    if img_ratio > box_ratio:
        w = box_w
        h = box_w / img_ratio
        x = box_x
        y = box_y + (box_h - h) / 2
    else:
        h = box_h
        w = box_h * img_ratio
        x = box_x + (box_w - w) / 2
        y = box_y

    # Subtle frame card behind picture
    card = slide.shapes.add_shape(
        MSO_SHAPE.ROUNDED_RECTANGLE,
        Inches(x - 0.06), Inches(y - 0.06), Inches(w + 0.12), Inches(h + 0.12)
    )
    card.fill.solid()
    card.fill.fore_color.rgb = C_CARD
    card.line.color.rgb = C_BORDER
    card.line.width = Pt(1)

    slide.shapes.add_picture(img_path, Inches(x), Inches(y), width=Inches(w), height=Inches(h))


def build_pptx():
    prs = Presentation()
    prs.slide_width = Inches(13.333)
    prs.slide_height = Inches(7.5)
    blank_layout = prs.slide_layouts[6]

    # SLIDE 1: Cover Slide
    s1 = prs.slides.add_slide(blank_layout)
    bg1 = s1.shapes.add_shape(MSO_SHAPE.RECTANGLE, 0, 0, prs.slide_width, prs.slide_height)
    bg1.fill.solid()
    bg1.fill.fore_color.rgb = C_NAVY
    bg1.line.fill.background()

    stripe = s1.shapes.add_shape(MSO_SHAPE.RECTANGLE, 0, Inches(0), Inches(0.28), prs.slide_height)
    stripe.fill.solid()
    stripe.fill.fore_color.rgb = C_RED
    stripe.line.fill.background()

    tb1 = s1.shapes.add_textbox(Inches(0.85), Inches(0.85), Inches(11.8), Inches(5.8))
    tf1 = tb1.text_frame
    tf1.word_wrap = True

    p0 = tf1.paragraphs[0]
    r0 = p0.add_run()
    r0.text = "TUGAS AKHIR MATA KULIAH TEKNOLOGI BIG DATA — GASAL 2026/2027"
    r0.font.name = "Calibri"
    r0.font.size = Pt(14)
    r0.font.bold = True
    r0.font.color.rgb = RGBColor(0x7D, 0xD3, 0xFC)

    p_ttl = tf1.add_paragraph()
    p_ttl.space_before = Pt(14)
    p_ttl.space_after = Pt(16)
    rt = p_ttl.add_run()
    rt.text = (
        "Sistem Terpadu Pemantauan Spatio-Temporal Titik Api (Hotspot)\n"
        "dan Peringatan Dini Kebakaran Hutan & Lahan di Indonesia\n"
        "Menggunakan Arsitektur Big Data End-to-End"
    )
    rt.font.name = "Calibri"
    rt.font.size = Pt(30)
    rt.font.bold = True
    rt.font.color.rgb = C_WHITE

    p_stk = tf1.add_paragraph()
    p_stk.space_after = Pt(24)
    rs = p_stk.add_run()
    rs.text = "Tech Stack: Apache Kafka 3.x  •  PySpark Structured Streaming 4.2  •  Apache HBase 2.6  •  Parquet Snappy  •  FastAPI  •  Streamlit GIS"
    rs.font.name = "Calibri"
    rs.font.size = Pt(15)
    rs.font.color.rgb = RGBColor(0xE2, 0xE8, 0xF0)

    p_hdr = tf1.add_paragraph()
    rh = p_hdr.add_run()
    rh.text = "Disusun oleh Kelompok 6:"
    rh.font.name = "Calibri"
    rh.font.size = Pt(16)
    rh.font.bold = True
    rh.font.color.rgb = RGBColor(0xFD, 0xBA, 0x74)

    for name, npm in GROUP_MEMBERS:
        pm = tf1.add_paragraph()
        pm.space_before = Pt(4)
        rm = pm.add_run()
        rm.text = f"   •  {name} ({npm})"
        rm.font.name = "Calibri"
        rm.font.size = Pt(15)
        rm.font.color.rgb = C_WHITE

    # Content Slides 2..15
    for spec in SLIDES_SPEC:
        sl = prs.slides.add_slide(blank_layout)
        add_header_bar(sl, prs, spec["tag"], spec["title"], spec["num"], total_slides=15)
        lay = spec["layout"]

        if lay == "two_cards":
            for idx_c, (ctitle, cbullets, cx) in enumerate([
                (spec["left_title"], spec["left_bullets"], 0.5),
                (spec["right_title"], spec["right_bullets"], 6.8),
            ]):
                card = sl.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, Inches(cx), Inches(1.35), Inches(6.0), Inches(5.55))
                card.fill.solid()
                card.fill.fore_color.rgb = C_CARD
                card.line.color.rgb = C_BORDER
                card.line.width = Pt(1.2)

                tb = sl.shapes.add_textbox(Inches(cx + 0.25), Inches(1.52), Inches(5.5), Inches(5.2))
                tf = tb.text_frame
                tf.word_wrap = True
                ph = tf.paragraphs[0]
                ph.space_after = Pt(10)
                rh = ph.add_run()
                rh.text = ctitle
                rh.font.name = "Calibri"
                rh.font.size = Pt(19)
                rh.font.bold = True
                rh.font.color.rgb = C_RED if idx_c == 0 else C_NAVY

                for b in cbullets:
                    pb = tf.add_paragraph()
                    pb.space_after = Pt(10)
                    rb = pb.add_run()
                    rb.text = "•  " + b
                    rb.font.name = "Calibri"
                    rb.font.size = Pt(14.5)
                    rb.font.color.rgb = C_DARK

        elif lay == "full_image":
            add_fitted_picture(sl, os.path.join(SHOTS_DIR, spec["img"]), 0.55, 1.25, 12.23, 5.35)
            cb = sl.shapes.add_textbox(Inches(0.55), Inches(6.68), Inches(12.23), Inches(0.4))
            ctf = cb.text_frame
            ctf.word_wrap = True
            cp = ctf.paragraphs[0]
            cp.alignment = PP_ALIGN.CENTER
            cr = cp.add_run()
            cr.text = spec["caption"]
            cr.font.name = "Calibri"
            cr.font.size = Pt(12.5)
            cr.font.bold = True
            cr.font.color.rgb = C_NAVY

        elif lay == "dual_image":
            add_fitted_picture(sl, os.path.join(SHOTS_DIR, spec["img1"]), 0.45, 1.30, 6.05, 4.95)
            add_fitted_picture(sl, os.path.join(SHOTS_DIR, spec["img2"]), 6.83, 1.30, 6.05, 4.95)
            for cx, cap_txt in [(0.45, spec["cap1"]), (6.83, spec["cap2"])]:
                cb = sl.shapes.add_textbox(Inches(cx), Inches(6.35), Inches(6.05), Inches(0.68))
                ctf = cb.text_frame
                ctf.word_wrap = True
                cp = ctf.paragraphs[0]
                cp.alignment = PP_ALIGN.CENTER
                cr = cp.add_run()
                cr.text = cap_txt
                cr.font.name = "Calibri"
                cr.font.size = Pt(12)
                cr.font.bold = True
                cr.font.color.rgb = C_DARK

        elif lay == "image_right":
            # Left explanation card
            card = sl.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, Inches(0.45), Inches(1.30), Inches(4.55), Inches(5.60))
            card.fill.solid()
            card.fill.fore_color.rgb = C_CARD
            card.line.color.rgb = C_BORDER
            card.line.width = Pt(1.2)

            tb = sl.shapes.add_textbox(Inches(0.65), Inches(1.48), Inches(4.15), Inches(5.25))
            tf = tb.text_frame
            tf.word_wrap = True
            ph = tf.paragraphs[0]
            ph.space_after = Pt(10)
            rh = ph.add_run()
            rh.text = "Poin Kunci Implementasi & Analisis"
            rh.font.name = "Calibri"
            rh.font.size = Pt(16.5)
            rh.font.bold = True
            rh.font.color.rgb = C_NAVY

            for b in spec["bullets"]:
                pb = tf.add_paragraph()
                pb.space_after = Pt(10)
                rb = pb.add_run()
                rb.text = "•  " + b
                rb.font.name = "Calibri"
                rb.font.size = Pt(13.2)
                rb.font.color.rgb = C_DARK

            # Right large screenshot
            add_fitted_picture(sl, os.path.join(SHOTS_DIR, spec["img"]), 5.20, 1.30, 7.68, 5.60)

    prs.save(PPTX_OUT)
    shutil.copy2(PPTX_OUT, PPTX_ROOT)
    print(f"[PPTX] Saved: {PPTX_OUT} & {PPTX_ROOT}")


def build_slides_markdown():
    md = [
        "# SLIDE PRESENTASI TUGAS AKHIR TEKNOLOGI BIG DATA",
        "## Sistem Terpadu Pemantauan Spatio-Temporal Titik Api (*Hotspot*) dan Peringatan Dini Kebakaran Hutan & Lahan di Indonesia Menggunakan Arsitektur Big Data End-to-End",
        "",
        "**Berkas PowerPoint Resmi:** `PPT_Tugas_Akhir_Kelompok6.pptx` (15 Slide Widescreen 16:9)  ",
        "**Kelompok 6:**",
    ]
    for name, npm in GROUP_MEMBERS:
        md.append(f"- **{name}** ({npm})")
    md.extend(["", "---", ""])

    md.extend([
        "### SLIDE 1: Judul & Identitas Kelompok 6",
        "- **Judul:** Sistem Terpadu Pemantauan Spatio-Temporal Titik Api (*Hotspot*) & Peringatan Dini Karhutla Nasional",
        "- **Tech Stack:** Apache Kafka 3.x • PySpark Structured Streaming 4.2 • Apache HBase 2.6 • Parquet Snappy • FastAPI • Streamlit GIS",
        "",
        "---",
        "",
    ])

    for spec in SLIDES_SPEC:
        md.append(f"### SLIDE {spec['num']}: {spec['title']}")
        md.append(f"*Kategori Rubrik: {spec['tag']}*")
        md.append("")
        lay = spec["layout"]
        if lay == "two_cards":
            md.append(f"**{spec['left_title']}**")
            for b in spec["left_bullets"]:
                md.append(f"- {b}")
            md.append("")
            md.append(f"**{spec['right_title']}**")
            for b in spec["right_bullets"]:
                md.append(f"- {b}")
        elif lay == "full_image":
            md.append(f"![{spec['title']}](shots/{spec['img']})")
            md.append(f"*{spec['caption']}*")
        elif lay == "dual_image":
            md.append(f"![{spec['cap1']}](shots/{spec['img1']})")
            md.append(f"*{spec['cap1']}*")
            md.append("")
            md.append(f"![{spec['cap2']}](shots/{spec['img2']})")
            md.append(f"*{spec['cap2']}*")
        elif lay == "image_right":
            for b in spec["bullets"]:
                md.append(f"- {b}")
            md.append("")
            md.append(f"![{spec['title']}](shots/{spec['img']})")
        md.extend(["", "---", ""])

    with open(MD_SLIDES_OUT, "w", encoding="utf-8") as f:
        f.write("\n".join(md).strip() + "\n")
    print(f"[MD SLIDES] Saved: {MD_SLIDES_OUT}")


if __name__ == "__main__":
    build_slides_markdown()
    build_pptx()
