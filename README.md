# Khanza HMS Mobile JKN Service

Layanan sinkronisasi otomatis **Antrean RS BPJS Kesehatan v2** untuk **SIMKES Khanza** berbasis Python & Docker, dilengkapi dashboard web FastAPI + Server-Sent Events (SSE) pada port `5105`.

Service ini dirancang untuk berjalan terus-menerus (*headless worker*) di server rumah sakit/klinik guna menjaga pelaporan **Task ID 1–7 & Task 99**, pendaftaran antrean **Non-JKN (`/antrean/add`)**, antrean **Farmasi (`/antrean/farmasi/add`)**, serta memudahkan tim IT/RM melakukan inspeksi dan pemulihan (*recovery*) antrean secara terpusat.

---

## Daftar Isi

1. [Fitur Utama](#1-fitur-utama)
2. [Arsitektur & Alur Sinkronisasi](#2-arsitektur--alur-sinkronisasi)
3. [Struktur Direktori Proyek](#3-struktur-direktori-proyek)
4. [Prasyarat & Kebutuhan Database Khanza](#4-prasyarat--kebutuhan-database-khanza)
5. [Panduan Instalasi & Menjalankan](#5-panduan-instalasi--menjalankan)
6. [Konfigurasi Lengkap (`config.json` & Environment Variable)](#6-konfigurasi-lengkap-configjson--environment-variable)
7. [Panduan Penggunaan Dashboard Web](#7-panduan-penggunaan-dashboard-web)
8. [Ringkasan Endpoint API](#8-ringkasan-endpoint-api)
9. [Keamanan & Kesiapan Publikasi](#9-keamanan--kesiapan-publikasi)
10. [Pengujian & Troubleshooting](#10-pengujian--troubleshooting)
11. [Dokumentasi Lanjutan](#11-dokumentasi-lanjutan)

---

## 1. Fitur Utama

- **Background Sync Worker (`SyncRunner`)**:
  - Menjalankan siklus sinkronisasi periodik (default setiap 5 menit pada detik ke-1) dan mendukung pemicu manual serta *pause/resume*.
  - Mendukung *daily reset* rentang tanggal otomatis (default `01:01:01`) dengan *catch-up window* 300 detik.
- **Tiga Alur Sinkronisasi Terpadu**:
  1. **Alur 1 — Pembatalan & Task 99**: Mengirim `/antrean/batal` untuk pembatalan yang belum terkirim, lalu mengirim Task `99` ke `/antrean/updatewaktu` (termasuk retry independen jika `/antrean/batal` sudah terkirim tetapi Task `99` belum tercatat).
  2. **Alur 2 — Check-in Mobile JKN (Task 1–7 & 99)**: Memproses pasien berstatus `Checkin` pada `referensi_mobilejkn_bpjs` secara bertahap dari Task `1` hingga `7` (beserta `/antrean/farmasi/add` sebelum Task `6`) dan Task `99` bila batal.
  3. **Alur 3 — Onsite / Non-JKN**: Mendaftarkan pasien onsite non-BPJS ke `/antrean/add` dan meneruskan Task `1–7` & `99` untuk seluruh registrasi onsite yang belum masuk `referensi_mobilejkn_bpjs`.
- **Rekonsiliasi Otomatis Anti-Duplikasi**:
  - Selalu memanggil `/antrean/getlisttask` sebelum mengirim `updatewaktu`. Jika task sudah ada di server BPJS namun hilang di tabel lokal Khanza, timestamp langsung disinkronkan ke lokal tanpa pengiriman ulang.
  - Menggunakan *striped lock* per `no_rawat` agar worker otomatis dan pengiriman manual tidak saling bertabrakan.
- **Dashboard Web Real-Time (`:5105`)**:
  - **Monitor Sync**: Streaming log & metrik siklus via SSE (`/api/events`), filter level/teks, dan ekspor log `.txt`.
  - **Data Antrean & Kroscek**: Inspeksi tabel Check-in, Antrean Batal, dan Onsite lengkap dengan status `T1..T7`, `T99`, jejak aktivitas klinis, status kroscek (`Terlayani (Lengkap)`, `Terlayani (Task Macet)`, dll.), timeline layanan pasien, serta modal **Kirim Manual Task**.
  - **Server BPJS**: Dashboard Waktu Tunggu (harian/bulanan), Data Pendaftaran BPJS + kroscek ke DB Khanza, serta Jadwal Dokter HFIS + pembandingan jadwal lokal Khanza.
  - **Diagnostik & Config**: Pengujian koneksi DB, koneksi + dekripsi AES-256-CBC/LZString BPJS, audit kelengkapan mapping poli/dokter/jadwal, dan tampilan konfigurasi read-only tersanitasi.

---

## 2. Arsitektur & Alur Sinkronisasi

```mermaid
flowchart LR
    DB[("MySQL / MariaDB<br/>SIMKES Khanza")] <--> Repo["MobileJknRepository<br/>(PyMySQL + RLock)"]
    Repo <--> Engine["MobileJknSyncEngine<br/>(Alur 1 -> 2 -> 3)"]
    Engine <--> Client["MobileJknClient<br/>(HMAC + AES-256 + LZString)"]
    Client <--> BPJS["Web Service BPJS<br/>Antrean RS v2"]
    Runner["SyncRunner<br/>(Background Thread)"] --> Engine
    Web["FastAPI Web & SSE (:5105)"] --> Runner
    Web --> Repo
    Web --> Client
    Browser["Browser Operator / IT RS"] <--> Web
```

Penjelasan rinci tiap lapisan, formula perhitungan waktu Task `1–7`, aturan klasifikasi kroscek, dan model konkurensi tersedia di [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

---

## 3. Struktur Direktori Proyek

```text
Service_SIMRS_MJKN-Docker/
├── app.py                        # Entrypoint lokal (menjalankan Uvicorn pada port 5105)
├── compose.yaml                  # Konfigurasi Docker Compose untuk deployment container
├── Dockerfile                    # Multi-stage build (python:3.12-slim, non-root appuser)
├── config.example.json           # Template konfigurasi JSON bebas kredensial
├── .env.example                  # Template environment variable MJKN_* bebas kredensial
├── pyproject.toml                # Metadata proyek, dependensi, dan konfigurasi pytest
├── requirements.txt              # Daftar dependensi runtime Python
├── docs/
│   ├── ARCHITECTURE.md           # Arsitektur internal, alur data, rumus Task ID & enkripsi
│   └── API_REFERENCE.md          # Dokumentasi detail seluruh endpoint REST & SSE
├── src/mobilejkn/
│   ├── __init__.py               # Versi paket (0.2.0)
│   ├── config.py                 # Schema AppConfig (termasuk AplicaresConfig), validasi & sanitasi
│   ├── runner.py                 # Background SyncRunner (Mobile JKN + Aplicares), log deque & snapshot
│   ├── bpjs/
│   │   ├── aplicares_client.py   # HTTP client BPJS Aplicares (kredensial terpisah)
│   │   ├── auth.py               # HMAC-SHA256 headers, AES-256-CBC & URI-safe LZString
│   │   └── client.py             # HTTP client BPJS Antrean RS v2
│   ├── db/
│   │   ├── connection.py         # DatabaseManager (PyMySQL reconnect & RLock)
│   │   └── repositories.py       # Query SQL terparameterisasi untuk tabel SIMKES Khanza
│   ├── services/
│   │   ├── aplicares_sync.py     # Engine hitung bed live, kroscek RS vs BPJS & sync Aplicares
│   │   ├── day_mapper.py         # Pemetaan hari Python -> nama hari Khanza (AKHAD..SABTU)
│   │   ├── queue_queries.py      # Agregasi tabel antrean & status kroscek untuk Web UI
│   │   ├── scheduler.py          # Kalkulasi jadwal sync & daily reset catch-up
│   │   ├── service_detector.py   # Deteksi timeline layanan, kroscek & rencana manual task
│   │   ├── sync_engine.py        # Orkestrator Alur 1, Alur 2, Alur 3 & manual send
│   │   └── task_calculator.py    # Rumus waktu T1-T3, parser datetime & builder payload BPJS
│   └── web/
│       ├── app.py                # FastAPI router, lifespan worker, REST & SSE endpoints
│       └── static/               # Frontend SPA (index.html, app.js, styles.css)
└── tests/                        # Suite unit & API test (pytest)
```

---

## 4. Prasyarat & Kebutuhan Database Khanza

### Prasyarat Runtime
- **Docker**: Docker Engine + Docker Compose v2 (direkomendasikan untuk produksi), **atau**
- **Lokal**: Python `>= 3.12` dengan akses jaringan ke server MySQL/MariaDB SIMKES Khanza dan API BPJS Kesehatan.

### Tabel SIMKES Khanza yang Digunakan
Pastikan user database MySQL memiliki hak `SELECT` pada tabel-tabel Khanza berikut, serta `INSERT` pada `referensi_mobilejkn_bpjs_taskid` dan `UPDATE` pada `referensi_mobilejkn_bpjs_batal`:

| Kategori | Tabel | Tujuan |
| --- | --- | --- |
| **Referensi & Mapping** | `password_asuransi`, `maping_poli_bpjs`, `maping_dokter_dpjpvclaim`, `jadwal` | Kode bayar BPJS (`kd_pj`), mapping kode poli/dokter BPJS, dan jadwal praktek (`hari_kerja`, `jam_mulai`, `jam_selesai`, `kuota`). |
| **Antrean Mobile JKN** | `referensi_mobilejkn_bpjs`, `referensi_mobilejkn_bpjs_batal`, `referensi_mobilejkn_bpjs_taskid` | Data booking check-in, antrean batal + status kirim, serta log Task ID lokal yang sudah terkonfirmasi BPJS. |
| **Registrasi & Master** | `reg_periksa`, `pasien`, `poliklinik`, `dokter` | Data kunjungan onsite/check-in, status pelayanan (`stts`), identitas non-sensitif (`no_rkm_medis`, `nm_pasien`), poli, dan dokter. |
| **Klinis & Farmasi** | `pemeriksaan_ralan`, `mutasi_berkas`, `resep_obat`, `resep_dokter_racikan` | Sumber timestamp Task 4, Task 5, Task 6, Task 7, dan status resep racikan/non-racikan. |
| **Aplicares Bed** *(opsional)* | `aplicare_ketersediaan_kamar`, `kamar`, `bangsal`, `setting` | Mapping kelas/bangsal Aplicares, hitung kapasitas & bed `KOSONG` real-time (`statusdata='1'`), serta `setting.kode_ppk`. |
| **Timeline Tambahan** *(opsional)* | `rawat_jl_dr`, `rawat_jl_pr`, `rawat_jl_drpr`, `permintaan_lab`, `permintaan_radiologi`, `nota_jalan` | Inspeksi jejak layanan klinis & status kroscek pada dashboard (otomatis dilewati dengan aman jika tabel tidak tersedia). |

---

## 5. Panduan Instalasi & Menjalankan

### Opsi A: Docker Compose (Direkomendasikan)

1. **Clone repository** lalu masuk ke direktori proyek:
   ```bash
   git clone <url-repo-anda>
   cd Service_SIMRS_MJKN-Docker
   ```

2. **Siapkan file konfigurasi `config.json`** *(WAJIB dibuat sebagai file sebelum `docker compose up`)*:
   ```bash
   cp config.example.json config.json
   ```
   *(Di PowerShell: `Copy-Item config.example.json config.json`)*

   > **Penting:** Pada `compose.yaml`, `./config.json` di-mount ke `/app/config.json:ro`. Jika file `config.json` belum ada saat `docker compose up` dijalankan, Docker akan membuat **folder** kosong bernama `config.json` dan container akan gagal membaca konfigurasi.

3. **Isi kredensial DB Khanza & BPJS** pada `config.json` (atau gunakan file `.env` untuk menimpa via `MJKN_*`).

4. **Build dan jalankan container**:
   ```bash
   docker compose up -d --build
   ```

5. **Verifikasi service berjalan**:
   ```bash
   curl http://localhost:5105/health
   ```
   Lalu buka `http://localhost:5105` di browser.

---

### Opsi B: Menjalankan Secara Lokal (Python)

1. **Buat virtual environment & install dependensi**:
   ```bash
   python -m venv .venv
   # Linux/macOS: source .venv/bin/activate
   # Windows PowerShell: .venv\Scripts\Activate.ps1
   pip install -r requirements.txt
   ```

2. **Siapkan `config.json`** (atau atur environment variables `MJKN_*`):
   ```bash
   cp config.example.json config.json
   ```

3. **Jalankan service**:
   ```bash
   python app.py
   ```
   Atau langsung via Uvicorn dengan `--app-dir src`:
   ```bash
   uvicorn mobilejkn.web.app:app --app-dir src --host 0.0.0.0 --port 5105 --workers 1
   ```
   > Gunakan selalu `--workers 1` karena `SyncRunner` dan buffer log berjalan in-memory pada satu proses worker.

---

## 6. Konfigurasi Lengkap (`config.json` & Environment Variable)

Urutan prioritas pemuatan konfigurasi oleh `load_runtime_config()`:
1. **Default bawaan** di dataclass `AppConfig` (`src/mobilejkn/config.py`).
2. **File JSON** dari `MJKN_CONFIG_PATH` (jika diset) atau `./config.json` (jika ada).
3. **Environment variable `MJKN_*`** menimpa nilai dari file JSON.

### Contoh Struktur `config.json`
```json
{
  "database": {
    "host": "192.168.1.10",
    "port": 3306,
    "database": "sik",
    "user": "khanza_sync",
    "password": "ISI_PASSWORD_DB",
    "connect_timeout": 10
  },
  "bpjs": {
    "base_url": "https://apijkn.bpjs-kesehatan.go.id/antreanrs",
    "cons_id": "ISI_CONS_ID",
    "secret_key": "ISI_SECRET_KEY",
    "user_key": "ISI_USER_KEY",
    "timeout_seconds": 15,
    "verify_ssl": true
  },
  "sync": {
    "interval_minutes": 5,
    "trigger_second": 1,
    "daily_reset_time": "01:01:01"
  },
  "ui": {
    "max_log_lines": 2000
  }
}
```

### Daftar Lengkap Environment Variable

| Variable | Deskripsi | Default | Validasi / Catatan |
| --- | --- | --- | --- |
| `MJKN_HOST` | Bind host server Uvicorn (`app.py`) | `0.0.0.0` | — |
| `MJKN_PORT` | Port HTTP server (`app.py`) | `5105` | — |
| `MJKN_LOG_LEVEL` | Level log Uvicorn (`app.py`) | `info` | `debug`, `info`, `warning`, `error` |
| `MJKN_CONFIG_PATH` | Path ke file `config.json` | `./config.json` *(container: `/app/config.json`)* | Jika file tidak ada, fallback ke default |
| `MJKN_DB_HOST` | Host MySQL/MariaDB Khanza | `localhost` | — |
| `MJKN_DB_PORT` | Port database | `3306` | `1` – `65535` |
| `MJKN_DB_NAME` | Nama database Khanza | `sik` | — |
| `MJKN_DB_USER` | User database | `root` | — |
| `MJKN_DB_PASSWORD` | Password database | `""` | — |
| `MJKN_DB_CONNECT_TIMEOUT` | Timeout koneksi DB (detik) | `10` | `>= 1` |
| `MJKN_BPJS_BASE_URL` | Base URL Web Service Antrean RS BPJS | `https://apijkn-dev.bpjs-kesehatan.go.id/antreanrs_dev` | PROD: `https://apijkn.bpjs-kesehatan.go.id/antreanrs` |
| `MJKN_BPJS_CONS_ID` | Consumer ID BPJS | `""` | — |
| `MJKN_BPJS_SECRET_KEY` | Secret Key BPJS | `""` | — |
| `MJKN_BPJS_USER_KEY` | User Key Antrean RS BPJS | `""` | — |
| `MJKN_BPJS_TIMEOUT_SECONDS` | Timeout HTTP client BPJS (detik) | `15` | `>= 1` |
| `MJKN_BPJS_VERIFY_SSL` | Verifikasi sertifikat SSL (`true`/`false`) | `false` | **Set `true` di PROD** |
| `MJKN_APLICARES_ENABLED` | Aktifkan auto-sync Aplicares di background | `false` | `true`/`false` |
| `MJKN_APLICARES_BASE_URL` | Base URL Web Service Aplicares BPJS | `https://new-api.bpjs-kesehatan.go.id/aplicaresws` | Otomatis dinormalisasi ke `.../rest` |
| `MJKN_APLICARES_KODE_PPK` | Kode PPK faskes untuk Aplicares | `""` | Kosong = baca otomatis `setting.kode_ppk` |
| `MJKN_APLICARES_CONS_ID` | Consumer ID khusus Aplicares | `""` | Terpisah dari `MJKN_BPJS_CONS_ID` |
| `MJKN_APLICARES_SECRET_KEY` | Secret Key khusus Aplicares | `""` | Terpisah dari `MJKN_BPJS_SECRET_KEY` |
| `MJKN_APLICARES_USER_KEY` | User Key khusus Aplicares | `""` | Terpisah dari `MJKN_BPJS_USER_KEY` |
| `MJKN_APLICARES_TIMEOUT_SECONDS` | Timeout HTTP client Aplicares (detik) | `15` | `>= 1` |
| `MJKN_APLICARES_VERIFY_SSL` | Verifikasi SSL Aplicares (`true`/`false`) | `false` | Set `true` jika sertifikat valid |
| `MJKN_APLICARES_SYNC_INTERVAL_MINUTES` | Interval auto-sync Aplicares (menit) | `60` | `>= 1` |
| `MJKN_APLICARES_UPDATE_LOCAL_TABLE` | Sinkronkan angka ke `aplicare_ketersediaan_kamar` | `true` | `true`/`false` |
| `MJKN_APLICARES_AVAILABILITY_MODE` | Cara isi `tersediapria`/`wanita`/`priawanita` | `khanza_service` | `khanza_service` (ketiganya = `tersedia`) atau `mixed` (`0, 0, tersedia`) |
| `MJKN_SYNC_INTERVAL_MINUTES` | Interval siklus sync otomatis (menit) | `5` | `>= 1` |
| `MJKN_SYNC_TRIGGER_SECOND` | Detik pemicu tiap kelipatan interval | `1` | `0` – `59` |
| `MJKN_SYNC_DAILY_RESET_TIME` | Jam reset filter tanggal harian | `01:01:01` | Format `HH:MM:SS` |
| `MJKN_UI_MAX_LOG_LINES` | Batas baris log di memori & UI | `2000` | `>= 1` |

---

## 7. Panduan Penggunaan Dashboard Web

Buka `http://<host-server>:5105` pada browser. Header selalu menampilkan badge lingkungan (`DEV` / `PROD`), status koneksi DB, status worker, dan hitung mundur siklus berikutnya.

1. **Monitor Sync**:
   - Atur rentang **Tanggal 1** & **Tanggal 2** (atau klik **Hari Ini**).
   - Klik **Jalankan Sekarang** untuk memicu siklus sync segera, atau **Pause / Resume** untuk menjeda pemicu otomatis.
   - Klik kartu metrik (**Diproses**, **Sukses**, **Gagal**, **Batal**) untuk memfilter log di bawahnya, atau ekspor log ke `.txt`.
2. **Data Antrean**:
   - Pilih rentang tanggal lalu klik **Muat Data** untuk melihat 3 tab: **Mobile JKN Check-in**, **Antrean Batal**, dan **Onsite / Non-JKN**.
   - Gunakan filter Poli, Dokter, dan **Status Kroscek** (mis. `Terlayani, Task Macet`, `Batal RS (Belum T99)`, `Belum Dilayani (Potensi Batal)`) untuk menemukan kunjungan bermasalah.
   - Klik ganda baris pasien (atau klik **Deteksi Layanan**) untuk membuka panel timeline klinis pasien.
   - Klik **Cek Task BPJS** atau **Kirim Manual Task** untuk:
     - Mengecek Task yang sudah masuk di server BPJS (`/antrean/getlisttask`) dan menyinkronkannya ke DB lokal bila perlu.
     - Menggunakan **Rapikan Urutan Waktu (+1 mnt)** jika timestamp lokal bertabrakan, lalu mengirim Task `1–7` terpilih secara berurutan.
3. **Server BPJS**:
   - **Dashboard Waktu Tunggu**: Menarik metrik rata-rata waktu tunggu T1–T6 per tanggal/bulan.
   - **Data Pendaftaran BPJS**: Menarik antrean di server BPJS (`Per Tanggal` atau `Aktif`) beserta hasil kroscek terhadap data Khanza lokal.
   - **Jadwal Dokter HFIS**: Mengecek jadwal HFIS berdasarkan Kode Poli BPJS dan membandingkannya dengan tabel `jadwal` Khanza.
4. **Diagnostik & Config**:
   - Jalankan **Test Koneksi DB**, **Test Koneksi BPJS** (memvalidasi signature + dekripsi AES-256-CBC/LZString via `/ref/poli`), **Test Koneksi Aplicares** (via `/rest/ref/kelas`), dan **Cek Mapping DB** (mendeteksi poli/dokter yang belum dimapping serta registrasi hari ini tanpa `jadwal`).
   - Menampilkan konfigurasi aktif secara read-only dengan seluruh kredensial disembunyikan (`has_password`, `has_cons_id`, `has_secret_key`, `has_user_key`).
5. **Aplicares Bed (`05 Aplicares Bed`)**:
   - Menampilkan kroscek langsung kapasitas & bed kosong Khanza (`kamar` + `bangsal` + `aplicare_ketersediaan_kamar`) vs data terdaftar di server BPJS Aplicares (`/rest/bed/read/{kodeppk}/...`).
   - Mendukung **Sync Semua ke BPJS**, **Referensi Kelas** (`/rest/ref/kelas`), **Tambah/Create Ruangan** (`/rest/bed/create/{kodeppk}`), **Update Ruangan** (`/rest/bed/update/{kodeppk}`), dan **Hapus Ruangan** (`/rest/bed/delete/{kodeppk}`).

---

## 8. Ringkasan Endpoint API

| Method | Path | Deskripsi |
| --- | --- | --- |
| `GET` | `/health` | Healthcheck service & status koneksi DB |
| `GET` | `/api/status` | Snapshot status `SyncRunner`, countdown & summary siklus terakhir |
| `GET` | `/api/logs` | Ambil log terbuffer (parameter opsional `after_seq`) |
| `DELETE` | `/api/logs` | Kosongkan buffer log di memori |
| `GET` | `/api/events` | Stream Server-Sent Events (`snapshot` & `update`) |
| `POST` | `/api/sync/trigger` | Picu satu siklus sinkronisasi manual |
| `POST` | `/api/sync/pause` | Pause / resume scheduler otomatis |
| `POST` | `/api/sync/date-range` | Ubah rentang tanggal aktif `SyncRunner` |
| `GET` | `/api/queues` | Muat tabel Check-in, Batal, dan Onsite + status Task & kroscek |
| `GET` | `/api/timeline` | Timeline aktivitas klinis untuk satu `no_rawat` |
| `GET` | `/api/manual/plan` | Rencana kandidat Task `1–7` untuk pengiriman manual |
| `POST` | `/api/manual/bpjs-tasks` | Cek `/antrean/getlisttask` BPJS & opsi sinkron ke lokal |
| `POST` | `/api/manual/send` | Kirim Task `1–7` terpilih ke BPJS secara sekuensial |
| `GET` | `/api/config` | Tampilkan konfigurasi aktif tersanitasi (tanpa rahasia) |
| `GET` | `/api/diagnostics/db` | Uji koneksi MySQL/MariaDB |
| `GET` | `/api/diagnostics/bpjs` | Uji koneksi, signature & dekripsi BPJS |
| `GET` | `/api/diagnostics/aplicares` | Uji koneksi & kredensial Aplicares (`/rest/ref/kelas`) |
| `GET` | `/api/diagnostics/mapping` | Audit `password_asuransi`, `maping_poli_bpjs`, `maping_dokter_dpjpvclaim` & `jadwal` |
| `GET` | `/api/bpjs/dashboard` | Dashboard waktu tunggu BPJS (harian/bulanan) |
| `GET` | `/api/bpjs/pendaftaran` | Data pendaftaran BPJS + kroscek lokal |
| `GET` | `/api/bpjs/jadwal` | Jadwal dokter HFIS + pembandingan jadwal Khanza |
| `GET` | `/api/aplicares/rooms` | Kroscek kamar RS real-time vs server BPJS Aplicares |
| `GET` | `/api/aplicares/ref-kelas` | Ambil daftar referensi kode kelas BPJS Aplicares |
| `POST` | `/api/aplicares/sync` | Jalankan sinkronisasi seluruh bed Aplicares sekarang |
| `POST` | `/api/aplicares/rooms/create` | Daftarkan ruangan baru ke Aplicares BPJS (+ opsi simpan lokal) |
| `POST` | `/api/aplicares/rooms/update` | Update kapasitas/tersedia satu ruangan ke Aplicares BPJS |
| `POST` | `/api/aplicares/rooms/delete` | Hapus satu ruangan dari Aplicares BPJS |

Detail schema request/response dan kode error tersedia di [docs/API_REFERENCE.md](docs/API_REFERENCE.md).

---

## 9. Keamanan & Kesiapan Publikasi

### Kebersihan Repository (Public GitHub)
- `.gitignore` mengabaikan seluruh file sensitif dan artefak build agar tidak pernah ter-commit ke repository publik:
  - `config.json`, `config.local.json`, `*.local.json`
  - `.env`, `.env.*` *(kecuali `.env.example`)*
  - `*.pem`, `*.key`, `*.crt`, `*.p12`, `*.pfx`
  - `build/`, `dist/`, `*.exe`, `*.spec`, `__pycache__/`, `.pytest_cache/`
- `config.example.json` dan `.env.example` hanya berisi nilai template tanpa kredensial nyata.
- Pastikan tidak pernah menjalankan `git add -f` pada file kredensial atau menyimpan password asli pada `compose.yaml`.

### Keamanan Operasional di Rumah Sakit
- **Akses Dashboard & API**: Aplikasi ini belum memiliki autentikasi pengguna bawaan. Pada server produksi, **jangan ekspos port `5105` ke internet publik**. Gunakan salah satu pola berikut:
  - Ubah mapping port di `compose.yaml` menjadi `"127.0.0.1:5105:5105"` lalu pasang *reverse proxy* (Nginx / Caddy / Traefik) dengan HTTPS dan Basic Auth/SSO.
  - Atau batasi akses port `5105` hanya dari VLAN/IP tim IT & Rekam Medis melalui firewall host.
- **Privasi Data Pasien (PII)**: Endpoint `/api/queues` tidak mengambil maupun menyerialisasi kolom `nik`, `nomorkartu`, atau `nohp` dari tabel `referensi_mobilejkn_bpjs`, dan `/api/config` tidak pernah menampilkan nilai `password`, `cons_id`, `secret_key`, atau `user_key`.
- **Verifikasi TLS BPJS**: Aktifkan `"verify_ssl": true` (atau `MJKN_BPJS_VERIFY_SSL=true`) pada lingkungan **PROD**. Gunakan `false` hanya pada lingkungan **DEV** apabila sertifikat server uji coba BPJS gagal diverifikasi.

---

## 10. Pengujian & Troubleshooting

### Menjalankan Unit & API Test
```bash
pip install -e ".[dev]"
# atau: pip install -r requirements.txt pytest httpx
python -m pytest -v
```

### Troubleshooting Umum

| Gejala | Penyebab Umum | Solusi |
| --- | --- | --- |
| Container gagal start dengan error `IsADirectoryError` pada `config.json` | `docker compose up` dijalankan sebelum file `config.json` dibuat | Hapus direktori `config.json` yang terlanjur dibuat Docker, jalankan `cp config.example.json config.json`, lalu `docker compose up -d`. |
| Test BPJS gagal: *dekripsi gagal* | `cons_id` atau `secret_key` tidak cocok dengan `base_url` (DEV vs PROD), atau jam server tidak sinkron NTP | Pastikan kredensial sesuai lingkungan (`DEV`/`PROD`) dan sinkronkan waktu host (`TZ=Asia/Jakarta`, NTP aktif) karena BPJS memakai `x-timestamp` UTC. |
| Pasien Onsite dilewati dengan catatan *Mapping dokter/poli BPJS kosong* | Poli atau dokter pada `reg_periksa` belum ada di `maping_poli_bpjs` / `maping_dokter_dpjpvclaim` | Buka tab **Diagnostik & Config → Cek Mapping DB** untuk melihat daftar tepat poli/dokter yang belum dimapping, lalu lengkapi di Khanza. |
| Pasien Onsite dilewati dengan catatan *Jadwal ... dokter/poli belum ada* | Tidak ada baris cocok di tabel `jadwal` untuk `hari_kerja` terkait | Pastikan tabel `jadwal` Khanza terisi (perhatikan Minggu memakai nama `AKHAD`). |
| Task `4` gagal dikirim manual | Task `3` belum tercatat di lokal/BPJS, atau waktu Task `4 <= Task 3` | Klik **Cek Task BPJS** lalu **Sinkronkan BPJS -> Lokal** jika Task 1–3 sudah ada di server BPJS, atau gunakan **Rapikan Urutan Waktu (+1 mnt)**. |

---

## 11. Dokumentasi Lanjutan

- [Arsitektur & Detail Teknis (`docs/ARCHITECTURE.md`)](docs/ARCHITECTURE.md)
- [Referensi REST & SSE API (`docs/API_REFERENCE.md`)](docs/API_REFERENCE.md)
