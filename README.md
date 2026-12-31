# SolarClear ☀️ Polusi udara dan daya surya di Bali

**Saat langit relatif cerah, apakah sinar matahari langsung cenderung melemah ketika konsentrasi partikel halus (PM2.5) meningkat?**

SolarClear menelusuri hubungan tersebut di Ubud, Bali, melalui proses **Extract, Transform, Load (ETL)**. Pipeline Python menggabungkan data kualitas udara dan cuaca dari dua API, lalu memperkirakan daya panel surya fotovoltaik (PV). Hasilnya tersimpan dalam **satu tabel PostgreSQL dengan tujuh kolom** yang bisa diperiksa dengan SQL dan dieksplorasi di Streamlit.

[Extract](#extract) · [Transform](#transform) · [Load](#load) · [Coba satu kasus](#coba-satu-kasus) · [Dashboard](#dashboard) · [Jalankan proyek](#jalankan-proyek)

```mermaid
flowchart LR
    A["OpenAQ"] --> T["Pandas + simulasi PV"]
    M["Open-Meteo"] --> T
    T --> P[("PostgreSQL")]
    P -.-> C["Ekspor CSV"]
    C --> D["Streamlit"]
    classDef source fill:#E2F3FE,stroke:#3885AF,color:#103D58
    classDef model fill:#FFF1C2,stroke:#C48A11,color:#5F4006
    classDef storage fill:#D8F5E9,stroke:#25876D,color:#124737
    classDef view fill:#F1EEFF,stroke:#8070BD,color:#392A6A
    class A,M source
    class T model
    class P storage
    class C,D view
```

[Pipeline utama](./pv_etl_pipeline.py#L294-L316) · [Simulasi panel](./pv_etl_pipeline.py#L235-L268) · [Kode dashboard](./dashboardbali_upgrade.py)

<details>
<summary><strong>English overview</strong></summary>

SolarClear explores how fine particulate pollution (PM2.5) relates to direct sunlight in Ubud, Bali. The Python pipeline retrieves sensor readings from OpenAQ and hourly weather data from Open-Meteo. It aligns local timestamps, pivots repeated measurements, and joins the two sources in Pandas.

Each matched hour becomes one row in PostgreSQL with weather data, PM2.5, and simulated solar panel output. An exported CSV feeds the Streamlit dashboard, where readers can filter by date and cloud cover. The power model uses irradiance and temperature. PM2.5 is a separate variable for exploring correlations.

</details>

## Extract

Pipeline meminta data untuk **22 Juni–19 November 2025**. OpenAQ menyediakan pembacaan per sensor, sedangkan Open-Meteo menyediakan satu rangkaian data per jam untuk koordinat Ubud.

| Sumber | Data yang diambil | Cara pengambilan |
| --- | --- | --- |
| [OpenAQ API v3](./pv_etl_pipeline.py#L43-L125) | PM1, PM2.5, kelembapan relatif, suhu, dan `um003` | Lima ID sensor, masing-masing dengan maksimal 1.000 pengukuran per halaman. Setiap catatan memuat waktu, parameter, dan nilai. |
| [Open-Meteo Archive](./pv_etl_pipeline.py#L147-L194) | Suhu dan kelembapan pada ketinggian 2 m, tutupan awan, presipitasi, radiasi gelombang pendek, radiasi langsung normal (DNI), dan radiasi difus | Permintaan per jam berdasarkan koordinat, dengan cache lokal dan percobaan ulang. |

## Transform

Pada data OpenAQ, satu baris memuat satu parameter. Pada data Open-Meteo, satu baris memuat beberapa variabel cuaca untuk satu jam. Pipeline mengolah keduanya dalam lima langkah.

1. **Samakan waktu.** Kedua sumber dikonversi ke WITA (`Asia/Makassar`, UTC+8). Setelah itu, kode melepas penanda zona waktu agar format waktu lokal keduanya sama.
2. **Ubah bentuk data.** [Pivot OpenAQ](./pv_etl_pipeline.py#L125-L144) mengubah baris parameter menjadi kolom. Jika satu parameter memiliki beberapa nilai pada waktu yang sama, Pandas menghitung rata-ratanya.
3. **Gabungkan berdasarkan waktu.** [Inner join](./pv_etl_pipeline.py#L218-L233) hanya menyimpan baris dengan waktu yang sama persis di kedua sumber. Kode mengganti nama `datetime_local` menjadi `timestamp` tanpa membulatkan menit.
4. **Tangani nilai kosong.** Pada baris yang lolos, kode mengisi PM2.5, DNI, dan radiasi difus yang kosong dengan nol. Karena itu, nilai nol pada PM2.5 bisa juga menandakan data yang hilang.
5. **Hitung daya.** Model memperkirakan radiasi yang diterima permukaan panel (*plane-of-array* atau POA), lalu mengoreksi daya berdasarkan estimasi suhu sel. Simulasi menggunakan panel **250 W** dengan kemiringan **10°**.

## Load

Tahap **Load** menyimpan hasil transformasi agar bisa digunakan kembali tanpa memanggil kedua API. Fungsi [`load_data_to_postgres()`](./pv_etl_pipeline.py#L280-L290) menggunakan `DataFrame.to_sql()` dan SQLAlchemy untuk menulis data ke tabel **`hourly_pv_data`** dalam database **`pv_analysis_db`**.

**Satu baris mewakili satu waktu yang cocok** dan memuat tujuh kolom. Saat memuat ulang data, pipeline mengganti seluruh tabel (`if_exists="replace"`). Simpan salinan tabel lama jika riwayatnya masih dibutuhkan.

<details>
<summary><strong>Lihat asal dan satuan setiap kolom</strong></summary>

| Kolom PostgreSQL | Asal atau perhitungan | Satuan |
| --- | --- | --- |
| `timestamp` | Waktu lokal yang cocok di kedua sumber | WITA |
| `pm25` | Konsentrasi PM2.5 dari OpenAQ | µg/m³ |
| `direct_normal_irradiance` | Radiasi langsung normal dari Open-Meteo | W/m² |
| `cloud_cover` | Tutupan awan dari Open-Meteo | % |
| `temperature_2m` | Suhu udara dari Open-Meteo pada ketinggian 2 m | °C |
| `poa_irradiance` | Estimasi radiasi pada permukaan panel | W/m² |
| `simulated_power_watt` | Estimasi daya listrik DC panel | W |

Radiasi gelombang pendek dan radiasi difus ikut membentuk nilai POA. Keduanya tidak disimpan sebagai kolom terpisah di [tabel akhir](./pv_etl_pipeline.py#L267-L276).

</details>

## Coba satu kasus

Misalkan kedua API mengembalikan data berikut pada **1 September 2025**. Angka ini dibuat untuk menunjukkan cara kerja pipeline.

| Sumber | Waktu | Data masukan |
| --- | --- | --- |
| OpenAQ | 15.00 WITA | Dua pembacaan PM2.5 sebesar 12 dan 18 µg/m³ |
| OpenAQ | 15.05 WITA | Satu pembacaan PM2.5 sebesar 24 µg/m³ |
| Open-Meteo | 07.00 UTC | DNI 600 W/m², radiasi difus 100 W/m², radiasi gelombang pendek 500 W/m², suhu 30 °C, tutupan awan 20% |

<details>
<summary><strong>Berapa baris yang masuk ke PostgreSQL? Klik untuk melihat jawabannya.</strong></summary>

**Satu baris.** Pukul 07.00 UTC sama dengan 15.00 WITA. Pivot menghasilkan PM2.5 sebesar **(12 + 18) / 2 = 15 µg/m³**. Pembacaan pukul 15.05 tidak memiliki pasangan cuaca sehingga gugur saat proses penggabungan.

Dengan rumus pada pipeline utama, hasil simulasi setelah pembulatan adalah **415,35 W/m²** untuk radiasi pada panel dan **95,44 W** untuk daya DC.

| Waktu lokal | PM2.5 | DNI | Awan | Suhu | POA | Daya DC |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 2025-09-01 15:00 | 15 | 600 | 20% | 30 °C | 415,35 | 95,44 W |

Jika hanya nilai PM2.5 yang berubah, estimasi daya pada baris ini tetap sama. Model menghitung daya dari radiasi, posisi matahari, konfigurasi panel, dan suhu. PM2.5 digunakan pada tahap analisis.

</details>

## Dashboard

Setelah data diekspor ke CSV, [dashboard Streamlit](./dashboardbali_upgrade.py#L23-L46) menampilkan grafik interaktif Plotly. Coba pilih satu rentang tanggal, lalu turunkan batas tutupan awan dari **30% ke 10%**.

- Pada [grafik waktu](./dashboardbali_upgrade.py#L114-L158), bandingkan puncak daya simulasi dengan kadar PM2.5 pada jam yang sama.
- Pada [diagram sebar](./dashboardbali_upgrade.py#L160-L191), amati perubahan pola antara PM2.5 dan DNI. Warna titik menunjukkan suhu udara.

**Cara membaca hasil.** Dashboard hanya menyertakan baris dengan daya simulasi positif. Nilai korelasi mengukur hubungan PM2.5 dengan **DNI**. PM2.5 tidak masuk langsung ke rumus daya panel. Korelasi ini saja belum cukup untuk menentukan berapa watt yang hilang akibat polusi.

## Jalankan proyek

<details>
<summary><strong>1 · Siapkan Python, PostgreSQL, dan akses OpenAQ</strong></summary>

Siapkan Python, database PostgreSQL khusus untuk proyek ini beserta `psql`, dan [API key OpenAQ](https://docs.openaq.org/using-the-api/api-key). Jalankan perintah berikut di lingkungan virtual Python yang aktif.

```bash
git clone https://github.com/fanTaux/PollutionImpactOnSolar.git
cd PollutionImpactOnSolar
python -m pip install pandas numpy requests openmeteo-requests requests-cache retry-requests
python -m pip install "SQLAlchemy>=2.0,<2.1" psycopg2-binary streamlit plotly statsmodels
```

Konfigurasi bawaan menggunakan PostgreSQL di `localhost:5432` dengan pengguna `postgres`. Jika database proyek belum ada, buat sekali dengan perintah berikut.

```bash
createdb -h localhost -U postgres pv_analysis_db
```

</details>

<details>
<summary><strong>2 · Jalankan ETL dan periksa hasilnya dengan SQL</strong></summary>

Dari direktori proyek, ketik `python` di terminal. Jalankan blok berikut di konsol Python agar kredensial hanya digunakan selama sesi berjalan.

```python
from getpass import getpass
from urllib.parse import quote
import pv_etl_pipeline as pipeline

pipeline.OPENAQ_API_KEY = getpass("OpenAQ API key > ")
pipeline.DB_PASS = quote(getpass("PostgreSQL password > "), safe="")
pipeline.run_pv_etl_pipeline()
```

Pipeline berhenti jika salah satu sumber atau hasil penggabungan kosong. Periksa pesan sukses pada tahap Load, lalu buka koneksi dari terminal lain di direktori proyek.

```bash
psql -h localhost -U postgres -d pv_analysis_db
```

Jalankan kueri berikut di `psql` untuk memeriksa cakupan waktu dan keunikan setiap baris.

```sql
SELECT
    COUNT(*) AS total_baris,
    COUNT(DISTINCT "timestamp") AS waktu_unik,
    MIN("timestamp") AS waktu_awal,
    MAX("timestamp") AS waktu_akhir,
    COUNT(*) FILTER (WHERE pm25 = 0) AS pm25_nol
FROM hourly_pv_data;
```

Bandingkan `total_baris` dengan jumlah baris pada log Load dan `waktu_unik`. Ketiganya seharusnya sama dan lebih besar dari nol. Jika `pm25_nol` tinggi, periksa kembali data sumber sebelum menafsirkan korelasi.

</details>

<details>
<summary><strong>3 · Ekspor tabel dan buka dashboard</strong></summary>

[Dashboard membaca berkas CSV lokal](./dashboardbali_upgrade.py#L10-L21). Ekspor tabel dari sesi `psql` tadi dengan satu baris perintah berikut. Berkas akan tersimpan di direktori tempat `psql` dijalankan.

```text
\copy (SELECT * FROM hourly_pv_data ORDER BY "timestamp") TO 'dataset_final_analisis_pv_BALI.csv' WITH (FORMAT csv, HEADER true)
```

Ketik `\q` untuk keluar dari `psql`, lalu jalankan Streamlit dari direktori yang memuat CSV tersebut.

```bash
python -m streamlit run dashboardbali_upgrade.py
```

Ulangi ekspor setelah memuat data baru agar dashboard menggunakan hasil terbaru.

</details>

<details>
<summary><strong>Apa fungsi tiga skrip Python lainnya?</strong></summary>

Repositori juga menyertakan alur terpisah berbasis CSV. [`openaqbali.py`](./openaqbali.py) dan [`meteobali.py`](./meteobali.py) menyimpan data dari masing-masing API. [`pv_simulation.py`](./pv_simulation.py#L121-L141) membaca kedua berkas dan menulis `dataset_final_analisis_pv.csv`.

Skrip simulasi terpisah menerapkan faktor efisiensi inverter 96% untuk menghitung daya AC. Pipeline PostgreSQL menyimpan daya DC. Panduan di atas menggunakan hasil PostgreSQL dan nama berkas yang sesuai dengan pembaca CSV di dashboard.

</details>

[Kembali ke alur ETL](#extract) · [Buka repositori](https://github.com/fanTaux/PollutionImpactOnSolar)
